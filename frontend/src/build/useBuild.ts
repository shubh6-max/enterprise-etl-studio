import { useCallback, useEffect, useReducer, useRef, useState } from 'react'
import { ApiError } from '../api/http'
import type { ProviderInfo } from '../api/providers'
import type { GateDecision } from './contract'
import { buildReducer, initialBuildState, type Tab } from './reducer'
import type { ThreadsApi } from './threadsApi'

export const BUILD_API_MISSING =
  "The build service isn't available yet. Run the app in demo mode (npm run dev:mock) to try the build flow."

function messageFor(err: unknown): string {
  return err instanceof ApiError ? err.message : 'Something went wrong. Try again.'
}

/** Build conversation state plus the actions that drive it through the transport. */
export function useBuild(api: ThreadsApi | null) {
  const [state, dispatch] = useReducer(buildReducer, initialBuildState)
  const [threadId, setThreadId] = useState<string | null>(null)
  const controller = useRef<AbortController | null>(null)
  const deciding = useRef(false)

  useEffect(() => () => controller.current?.abort(), [])

  const runStream = useCallback(async (call: (signal: AbortSignal) => Promise<void>) => {
    controller.current?.abort()
    const c = new AbortController()
    controller.current = c
    try {
      await call(c.signal)
    } catch (err) {
      if (!c.signal.aborted) dispatch({ type: 'error', message: messageFor(err) })
    } finally {
      if (!c.signal.aborted) dispatch({ type: 'stream.closed' })
    }
  }, [])

  const start = useCallback(
    async (text: string, provider: ProviderInfo['name'], connectionId: string) => {
      if (!api) return
      dispatch({ type: 'user.sent', text })
      let id: string
      try {
        id = (await api.createThread({ provider, connection_id: connectionId })).id
      } catch (err) {
        const message = err instanceof ApiError && err.status === 404 ? BUILD_API_MISSING : messageFor(err)
        dispatch({ type: 'error', message })
        return
      }
      setThreadId(id)
      await runStream((signal) => api.sendMessage(id, text, dispatch, signal))
    },
    [api, runStream],
  )

  const send = useCallback(
    async (text: string) => {
      if (!api || !threadId) return
      dispatch({ type: 'user.sent', text })
      await runStream((signal) => api.sendMessage(threadId, text, dispatch, signal))
    },
    [api, threadId, runStream],
  )

  const decide = useCallback(
    async (gateId: string, decision: GateDecision) => {
      // The ref blocks a second click that lands before React re-renders the disabled button.
      if (!api || !threadId || deciding.current) return
      deciding.current = true
      dispatch({ type: 'gate.deciding', decision })
      try {
        await runStream((signal) => api.resolveGate(threadId, gateId, decision, dispatch, signal))
      } finally {
        deciding.current = false
      }
    },
    [api, threadId, runStream],
  )

  const selectTab = useCallback((tab: Tab) => dispatch({ type: 'tab.selected', tab }), [])

  return { state, started: threadId !== null || state.timeline.length > 0, start, send, decide, selectTab }
}
