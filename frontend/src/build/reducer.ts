import { STAGES, type Artifacts, type BuildEvent, type GateDecision, type GateOpened, type Stage } from './contract'

export type Tab = 'spec' | 'sources' | 'profile' | 'lineage' | 'sql' | 'tests' | 'data'
export type StageStatus = 'todo' | 'current' | 'done' | 'failed'

/** The workspace tab that shows what a stage produces. */
export const STAGE_TAB: Record<Stage, Tab> = {
  requirements: 'spec',
  sources: 'sources',
  profile: 'profile',
  design: 'lineage',
  sql: 'sql',
  tests: 'tests',
  review: 'sql',
  deploy: 'lineage',
  schedule: 'lineage',
}

export const LOST_CONNECTION = 'The connection to the build was lost. Send your message again to continue.'

export type TimelineItem =
  | { kind: 'user'; id: string; text: string }
  | { kind: 'agent'; id: string; text: string; done: boolean }
  | { kind: 'stage'; id: string; stage: Stage; text: string; failed: boolean }
  | { kind: 'gate'; id: string; gate: GateOpened; decision: GateDecision | null; resolved: boolean }
  | { kind: 'error'; id: string; text: string }

export interface BuildState {
  /** idle: nothing running · working: an agent is busy · waiting: a gate needs the user · error: last turn failed */
  status: 'idle' | 'working' | 'waiting' | 'error'
  timeline: TimelineItem[]
  stages: Record<Stage, StageStatus>
  artifacts: Partial<Artifacts>
  openGate: GateOpened | null
  activeTab: Tab
  error: string | null
  /** True once the current stream reached a natural pause (message.done or gate.opened). */
  turnEnded: boolean
}

export type BuildAction =
  | BuildEvent
  | { type: 'user.sent'; text: string }
  | { type: 'gate.deciding'; decision: GateDecision }
  | { type: 'stream.closed' }
  | { type: 'tab.selected'; tab: Tab }

export const initialBuildState: BuildState = {
  status: 'idle',
  timeline: [],
  stages: Object.fromEntries(STAGES.map((s) => [s, 'todo'])) as Record<Stage, StageStatus>,
  artifacts: {},
  openGate: null,
  activeTab: 'spec',
  error: null,
  turnEnded: true,
}

const nextId = (s: BuildState) => `t${s.timeline.length}`

function updateGateItem(s: BuildState, change: Partial<Extract<TimelineItem, { kind: 'gate' }>>): TimelineItem[] {
  const gateId = s.openGate?.gate_id
  return s.timeline.map((item) => (item.kind === 'gate' && item.id === gateId ? { ...item, ...change } : item))
}

export function buildReducer(s: BuildState, a: BuildAction): BuildState {
  switch (a.type) {
    case 'user.sent':
      return {
        ...s,
        status: 'working',
        error: null,
        turnEnded: false,
        timeline: [...s.timeline, { kind: 'user', id: nextId(s), text: a.text }],
      }

    case 'message.delta': {
      const existing = s.timeline.some((i) => i.kind === 'agent' && i.id === a.message_id)
      const timeline: TimelineItem[] = existing
        ? s.timeline.map((i) => (i.kind === 'agent' && i.id === a.message_id ? { ...i, text: i.text + a.text } : i))
        : [...s.timeline, { kind: 'agent', id: a.message_id, text: a.text, done: false }]
      return { ...s, timeline, status: 'working', turnEnded: false }
    }

    case 'message.done':
      return {
        ...s,
        turnEnded: true,
        timeline: s.timeline.map((i) => (i.kind === 'agent' && i.id === a.message_id ? { ...i, done: true } : i)),
      }

    case 'stage.started': {
      const at = STAGES.indexOf(a.stage)
      const stages = Object.fromEntries(
        STAGES.map((stage, i) => [stage, i < at ? 'done' : i === at ? 'current' : 'todo']),
      ) as Record<Stage, StageStatus>
      return { ...s, stages, status: 'working', turnEnded: false, activeTab: STAGE_TAB[a.stage] }
    }

    case 'stage.completed':
      return {
        ...s,
        stages: { ...s.stages, [a.stage]: 'done' },
        turnEnded: false,
        timeline: [...s.timeline, { kind: 'stage', id: nextId(s), stage: a.stage, text: a.summary, failed: false }],
      }

    case 'stage.failed':
      return {
        ...s,
        stages: { ...s.stages, [a.stage]: 'failed' },
        turnEnded: false,
        timeline: [...s.timeline, { kind: 'stage', id: nextId(s), stage: a.stage, text: a.error, failed: true }],
      }

    case 'artifact.updated':
      return { ...s, artifacts: { ...s.artifacts, [a.kind]: a.data } }

    case 'gate.opened': {
      const { type: _type, ...rest } = a
      const gate: GateOpened = { type: 'gate.opened', ...rest }
      return {
        ...s,
        status: 'waiting',
        openGate: gate,
        turnEnded: true,
        timeline: [...s.timeline, { kind: 'gate', id: a.gate_id, gate, decision: null, resolved: false }],
      }
    }

    case 'gate.deciding':
      if (!s.openGate) return s
      return { ...s, status: 'working', turnEnded: false, timeline: updateGateItem(s, { decision: a.decision }) }

    case 'gate.resolved':
      if (s.openGate?.gate_id !== a.gate_id) return s
      return { ...s, openGate: null, timeline: updateGateItem(s, { resolved: true }) }

    case 'error': {
      // A decision that failed to reach the server must be retryable: clear it on the open gate.
      const timeline = s.openGate ? updateGateItem(s, { decision: null }) : s.timeline
      return {
        ...s,
        status: 'error',
        error: a.message,
        turnEnded: true,
        timeline: [...timeline, { kind: 'error', id: nextId(s), text: a.message }],
      }
    }

    case 'stream.closed':
      if (s.status === 'error') return s
      if (!s.turnEnded) {
        return {
          ...s,
          status: 'error',
          error: LOST_CONNECTION,
          turnEnded: true,
          timeline: [...s.timeline, { kind: 'error', id: nextId(s), text: LOST_CONNECTION }],
        }
      }
      return { ...s, status: s.openGate ? 'waiting' : 'idle' }

    case 'tab.selected':
      return { ...s, activeTab: a.tab }
  }
}
