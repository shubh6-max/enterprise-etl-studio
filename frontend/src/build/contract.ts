/**
 * Build conversation contract: SSE events from POST /threads/{id}/messages and
 * POST /threads/{id}/gates/{gate_id} (spec §6.8). Backend Phase 2 must emit exactly these shapes.
 * On the wire: SSE `event:` = `type`, `data:` = the JSON object without `type`.
 */

export const STAGES = ['requirements', 'sources', 'profile', 'design', 'sql', 'tests', 'review', 'deploy', 'schedule'] as const
export type Stage = (typeof STAGES)[number]

export const STAGE_LABEL: Record<Stage, string> = {
  requirements: 'Requirements',
  sources: 'Sources',
  profile: 'Profile',
  design: 'Design',
  sql: 'SQL',
  tests: 'Tests',
  review: 'Review',
  deploy: 'Deploy',
  schedule: 'Schedule',
}

export type ArtifactKind = 'spec' | 'sources' | 'profile' | 'design' | 'sql' | 'tests' | 'review' | 'lineage' | 'data'

export interface Artifacts {
  spec: { goal: string; outputs: string[]; grain: string; keys: string[]; freshness: string; assumptions: string[] }
  sources: { tables: { database: string; schema: string; name: string; rows: number | null }[] }
  profile: {
    tables: { name: string; rows: number; columns: { name: string; null_pct: number; distinct: number }[] }[]
    risks: string[]
  }
  design: { models: { name: string; layer: 'staging' | 'intermediate' | 'final'; description: string }[] }
  sql: { models: { name: string; sql: string }[] }
  tests: { results: { name: string; model: string; status: 'pass' | 'fail' | 'warn'; detail: string | null }[] }
  review: { findings: { severity: 'info' | 'warn' | 'error'; text: string }[] }
  lineage: {
    nodes: {
      id: string
      label: string
      kind: 'file' | 'source' | 'staging' | 'intermediate' | 'final'
      status: 'pending' | 'created'
    }[]
    edges: { source: string; target: string }[]
  }
  data: { model: string; columns: string[]; rows: (string | number | null)[][] }
}

export type GateKind = 'review' | 'enable'
export type Schedule = 'hourly' | 'daily' | 'manual'

export type GateDecision = { decision: 'approve'; schedule?: Schedule } | { decision: 'changes'; comment: string }

type ArtifactUpdated = { [K in ArtifactKind]: { type: 'artifact.updated'; kind: K; data: Artifacts[K] } }[ArtifactKind]

export type BuildEvent =
  | { type: 'message.delta'; message_id: string; text: string }
  | { type: 'message.done'; message_id: string }
  | { type: 'stage.started'; stage: Stage }
  | { type: 'stage.completed'; stage: Stage; summary: string }
  | { type: 'stage.failed'; stage: Stage; error: string }
  | ArtifactUpdated
  | { type: 'gate.opened'; gate_id: string; gate: GateKind; title: string; summary: string; objects: string[] }
  | { type: 'gate.resolved'; gate_id: string; decision: GateDecision['decision'] }
  | { type: 'error'; message: string }

export type GateOpened = Extract<BuildEvent, { type: 'gate.opened' }>

export const BUILD_EVENT_TYPES: readonly BuildEvent['type'][] = [
  'message.delta',
  'message.done',
  'stage.started',
  'stage.completed',
  'stage.failed',
  'artifact.updated',
  'gate.opened',
  'gate.resolved',
  'error',
]
