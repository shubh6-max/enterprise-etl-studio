/** Dev-only scripted stand-in for the thread API (VITE_MOCK_BUILD=1). Never bundled in production. */
import { ApiError } from '../../api/http'
import type { OnEvent, ThreadsApi } from '../threadsApi'
import { changes, deploy, enable, firstRequest, say, type Step } from './scenario'

interface MockThread {
  started: boolean
  openGate: { id: string; kind: 'review' | 'enable' } | null
  gateSeq: number
  done: boolean
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

async function play(steps: Step[], onEvent: OnEvent, signal: AbortSignal, delayMs: number, thread: MockThread) {
  for (const step of steps) {
    if (signal.aborted) return
    if (delayMs > 0) await sleep(delayMs)
    if (signal.aborted) return
    if (step.type === 'gate.opened') thread.openGate = { id: step.gate_id, kind: step.gate }
    onEvent(step)
  }
}

export function mockThreadsApi(delayMs = 350): ThreadsApi {
  const threads = new Map<string, MockThread>()

  function thread(id: string): MockThread {
    const t = threads.get(id)
    if (!t) throw new ApiError(404, 'Thread not found.')
    return t
  }

  return {
    async createThread() {
      const id = `mock-${threads.size + 1}`
      threads.set(id, { started: false, openGate: null, gateSeq: 0, done: false })
      return { id }
    },

    async sendMessage(threadId, _text, onEvent, signal) {
      const t = thread(threadId)
      let steps: Step[]
      if (t.openGate) {
        steps = say(
          t.openGate.kind === 'review'
            ? 'The review is waiting for your decision. Use the buttons on the card.'
            : 'The schedule is waiting for your choice. Use the card to turn it on.',
        )
      } else if (!t.started) {
        t.started = true
        steps = firstRequest(`review-${++t.gateSeq}`)
      } else {
        steps = say(
          t.done
            ? 'The pipeline is deployed. In the full app I can answer questions about it here.'
            : 'This demo answers questions once the full assistant is connected.',
        )
      }
      await play(steps, onEvent, signal, delayMs, t)
    },

    async resolveGate(threadId, gateId, decision, onEvent, signal) {
      const t = thread(threadId)
      const gate = t.openGate
      if (!gate || gate.id !== gateId) throw new ApiError(409, 'This decision is no longer needed.')
      t.openGate = null
      let steps: Step[]
      if (gate.kind === 'review') {
        steps =
          decision.decision === 'changes'
            ? changes(gateId, decision.comment, `review-${++t.gateSeq}`)
            : deploy(gateId, `enable-${++t.gateSeq}`)
      } else {
        t.done = true
        steps = enable(gateId, decision.decision === 'approve' ? (decision.schedule ?? 'manual') : 'manual')
      }
      await play(steps, onEvent, signal, delayMs, t)
    },
  }
}
