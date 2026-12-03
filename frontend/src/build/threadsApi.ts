import type { ProviderInfo } from '../api/providers'
import type { BuildEvent, GateDecision } from './contract'

export type OnEvent = (event: BuildEvent) => void

/** Transport for the build conversation (spec §6.8). Real HTTP/SSE or the dev mock. */
export interface ThreadsApi {
  createThread(input: { provider: ProviderInfo['name']; connection_id: string }): Promise<{ id: string }>
  sendMessage(threadId: string, text: string, onEvent: OnEvent, signal: AbortSignal): Promise<void>
  resolveGate(
    threadId: string,
    gateId: string,
    decision: GateDecision,
    onEvent: OnEvent,
    signal: AbortSignal,
  ): Promise<void>
}

export const MOCK_MODE = import.meta.env.VITE_MOCK_BUILD === '1'

/** The dynamic import keeps the mock (and its demo data) out of production bundles. */
export async function getThreadsApi(): Promise<ThreadsApi> {
  if (MOCK_MODE) return (await import('./mock/mockThreadsApi')).mockThreadsApi()
  return (await import('./httpThreadsApi')).httpThreadsApi
}
