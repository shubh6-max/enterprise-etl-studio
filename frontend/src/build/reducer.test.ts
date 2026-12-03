import { expect, test } from 'vitest'
import type { BuildEvent, GateOpened } from './contract'
import { LOST_CONNECTION, buildReducer, initialBuildState, type BuildAction, type BuildState } from './reducer'

const run = (actions: BuildAction[], from: BuildState = initialBuildState) => actions.reduce(buildReducer, from)

const REVIEW: GateOpened = {
  type: 'gate.opened',
  gate_id: 'g1',
  gate: 'review',
  title: 'Ready to deploy',
  summary: 'Creates 3 tables.',
  objects: ['etl.stg_orders'],
}

test('user message starts working', () => {
  const s = run([{ type: 'user.sent', text: 'Monthly revenue' }])
  expect(s.status).toBe('working')
  expect(s.timeline).toEqual([{ kind: 'user', id: 't0', text: 'Monthly revenue' }])
})

test('deltas stream into one agent message', () => {
  const s = run([
    { type: 'message.delta', message_id: 'm1', text: 'Found ' },
    { type: 'message.delta', message_id: 'm1', text: 'two tables.' },
    { type: 'message.done', message_id: 'm1' },
  ])
  expect(s.timeline).toEqual([{ kind: 'agent', id: 'm1', text: 'Found two tables.', done: true }])
})

test('stage.started marks current, earlier stages done, later todo, and follows the tab', () => {
  const s = run([{ type: 'stage.started', stage: 'profile' }])
  expect(s.stages.requirements).toBe('done')
  expect(s.stages.sources).toBe('done')
  expect(s.stages.profile).toBe('current')
  expect(s.stages.design).toBe('todo')
  expect(s.activeTab).toBe('profile')
})

test('looping back resets later stages to todo', () => {
  const s = run([{ type: 'stage.started', stage: 'review' }, { type: 'stage.started', stage: 'sql' }])
  expect(s.stages.sql).toBe('current')
  expect(s.stages.tests).toBe('todo')
  expect(s.stages.review).toBe('todo')
  expect(s.activeTab).toBe('sql')
})

test('user tab choice sticks until the next stage starts', () => {
  let s = run([{ type: 'stage.started', stage: 'sources' }, { type: 'tab.selected', tab: 'data' }])
  expect(s.activeTab).toBe('data')
  s = run([{ type: 'artifact.updated', kind: 'spec', data: SPEC }], s)
  expect(s.activeTab).toBe('data')
  s = run([{ type: 'stage.started', stage: 'design' }], s)
  expect(s.activeTab).toBe('lineage')
})

test('stage.completed adds a stage line', () => {
  const s = run([
    { type: 'stage.started', stage: 'profile' },
    { type: 'stage.completed', stage: 'profile', summary: '2 tables profiled' },
  ])
  expect(s.stages.profile).toBe('done')
  expect(s.timeline.at(-1)).toMatchObject({ kind: 'stage', stage: 'profile', text: '2 tables profiled', failed: false })
})

test('stage.failed marks the step failed and keeps working', () => {
  const s = run([
    { type: 'stage.started', stage: 'tests' },
    { type: 'stage.failed', stage: 'tests', error: '1 test failed; retrying.' },
  ])
  expect(s.stages.tests).toBe('failed')
  expect(s.status).toBe('working')
  expect(s.timeline.at(-1)).toMatchObject({ kind: 'stage', failed: true, text: '1 test failed; retrying.' })
})

test('artifact.updated stores data by kind', () => {
  const s = run([{ type: 'artifact.updated', kind: 'spec', data: SPEC }])
  expect(s.artifacts.spec).toEqual(SPEC)
})

test('gate.opened sets waiting and stops working', () => {
  const s = run([{ type: 'user.sent', text: 'x' }, REVIEW])
  expect(s.status).toBe('waiting')
  expect(s.openGate).toEqual(REVIEW)
  expect(s.timeline.at(-1)).toEqual({ kind: 'gate', id: 'g1', gate: REVIEW, decision: null, resolved: false })
})

test('deciding records the decision, then gate.resolved closes the gate', () => {
  let s = run([REVIEW, { type: 'gate.deciding', decision: { decision: 'approve' } }])
  expect(s.status).toBe('working')
  expect(s.timeline.at(-1)).toMatchObject({ decision: { decision: 'approve' }, resolved: false })
  s = run([{ type: 'gate.resolved', gate_id: 'g1', decision: 'approve' }], s)
  expect(s.openGate).toBeNull()
  expect(s.timeline.at(-1)).toMatchObject({ kind: 'gate', resolved: true, decision: { decision: 'approve' } })
})

test('an error while deciding re-opens the gate for another try', () => {
  const s = run([
    REVIEW,
    { type: 'gate.deciding', decision: { decision: 'approve' } },
    { type: 'error', message: "Can't reach the ETL Studio service. Start the backend and try again." },
  ])
  expect(s.openGate).toEqual(REVIEW)
  expect(s.timeline.find((i) => i.kind === 'gate')).toMatchObject({ decision: null, resolved: false })
})

test('message during an open gate keeps it open', () => {
  const s = run([REVIEW, { type: 'user.sent', text: 'why?' }, { type: 'message.delta', message_id: 'm2', text: 'Because.' }, { type: 'message.done', message_id: 'm2' }, { type: 'stream.closed' }])
  expect(s.openGate).toEqual(REVIEW)
  expect(s.status).toBe('waiting')
})

test('stream end after the turn finished goes idle', () => {
  const s = run([
    { type: 'user.sent', text: 'x' },
    { type: 'message.delta', message_id: 'm1', text: 'Done.' },
    { type: 'message.done', message_id: 'm1' },
    { type: 'stream.closed' },
  ])
  expect(s.status).toBe('idle')
  expect(s.error).toBeNull()
})

test('stream end without done stops working', () => {
  const s = run([
    { type: 'user.sent', text: 'x' },
    { type: 'stage.started', stage: 'sources' },
    { type: 'stream.closed' },
  ])
  expect(s.status).toBe('error')
  expect(s.error).toBe(LOST_CONNECTION)
  expect(s.timeline.at(-1)).toMatchObject({ kind: 'error', text: LOST_CONNECTION })
  expect(LOST_CONNECTION).toBe('The connection to the build was lost. Send your message again to continue.')
})

test('error event shows message and stops working', () => {
  const s = run([
    { type: 'user.sent', text: 'x' },
    { type: 'error', message: 'The model provider timed out. Try again.' },
    { type: 'stream.closed' },
  ])
  expect(s.status).toBe('error')
  expect(s.error).toBe('The model provider timed out. Try again.')
  expect(s.timeline.at(-1)).toMatchObject({ kind: 'error', text: 'The model provider timed out. Try again.' })
})

test('a new message clears the previous error', () => {
  const s = run([{ type: 'error', message: 'x' }, { type: 'user.sent', text: 'again' }])
  expect(s.error).toBeNull()
  expect(s.status).toBe('working')
})

const SPEC = {
  goal: 'Monthly revenue by region',
  outputs: ['fct_revenue_by_region'],
  grain: 'region × month',
  keys: ['region', 'month'],
  freshness: 'Hourly',
  assumptions: [],
} satisfies Extract<BuildEvent, { kind: 'spec' }>['data']
