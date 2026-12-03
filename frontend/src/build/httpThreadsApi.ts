import { fetchEventSource } from '@microsoft/fetch-event-source'
import { ApiError, SERVICE_DOWN, apiErrorFrom, apiFetch } from '../api/http'
import { BUILD_EVENT_TYPES, type BuildEvent, type GateDecision } from './contract'
import type { OnEvent, ThreadsApi } from './threadsApi'

const KNOWN = new Set<string>(BUILD_EVENT_TYPES)

/** POST `body` to `path` and feed every known SSE event to `onEvent`. No automatic retries. */
async function stream(path: string, body: unknown, onEvent: OnEvent, signal: AbortSignal): Promise<void> {
  await fetchEventSource(`/api${path}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', Accept: 'text/event-stream' },
    body: JSON.stringify(body),
    signal,
    openWhenHidden: true, // keep streaming when the tab is in the background
    async onopen(response) {
      if (!response.ok) throw await apiErrorFrom(response)
    },
    onmessage(msg) {
      if (!KNOWN.has(msg.event)) return
      const data = msg.data ? (JSON.parse(msg.data) as object) : {}
      onEvent({ type: msg.event, ...data } as BuildEvent)
    },
    onerror(err) {
      // Rethrowing stops the library's retry loop.
      throw err instanceof ApiError ? err : new ApiError(0, SERVICE_DOWN)
    },
  })
}

export const httpThreadsApi: ThreadsApi = {
  createThread: (input) => apiFetch<{ id: string }>('/threads', { method: 'POST', json: input }),
  sendMessage: (threadId, text, onEvent, signal) =>
    stream(`/threads/${encodeURIComponent(threadId)}/messages`, { text }, onEvent, signal),
  resolveGate: (threadId, gateId, decision: GateDecision, onEvent, signal) =>
    stream(
      `/threads/${encodeURIComponent(threadId)}/gates/${encodeURIComponent(gateId)}`,
      decision,
      onEvent,
      signal,
    ),
}
