import { expect, test } from 'vitest'
import type { ArtifactKind, BuildEvent } from '../contract'
import { mockThreadsApi } from './mockThreadsApi'

const signal = () => new AbortController().signal

async function collect(fn: (on: (e: BuildEvent) => void) => Promise<void>): Promise<BuildEvent[]> {
  const events: BuildEvent[] = []
  await fn((e) => events.push(e))
  return events
}

async function toReviewGate() {
  const api = mockThreadsApi(0)
  const { id } = await api.createThread({ provider: 'groq', connection_id: 'c1' })
  const events = await collect((on) => api.sendMessage(id, 'Monthly revenue by region', on, signal()))
  return { api, id, events }
}

test('mock first message ends at the review gate', async () => {
  const { events } = await toReviewGate()
  const last = events.at(-1)
  expect(last).toMatchObject({ type: 'gate.opened', gate: 'review', title: 'Ready to deploy' })
  const kinds = new Set(events.flatMap((e) => (e.type === 'artifact.updated' ? [e.kind] : [])))
  const all: ArtifactKind[] = ['spec', 'sources', 'profile', 'design', 'sql', 'tests', 'review', 'lineage', 'data']
  expect([...kinds].sort()).toEqual([...all].sort())
  const started = events.flatMap((e) => (e.type === 'stage.started' ? [e.stage] : []))
  expect(started).toEqual(['requirements', 'sources', 'profile', 'design', 'sql', 'tests', 'review'])
})

test('mock approve then enable completes', async () => {
  const { api, id, events } = await toReviewGate()
  const review = events.at(-1)
  if (review?.type !== 'gate.opened') throw new Error('expected a gate')
  const afterApprove = await collect((on) => api.resolveGate(id, review.gate_id, { decision: 'approve' }, on, signal()))
  expect(afterApprove[0]).toEqual({ type: 'gate.resolved', gate_id: review.gate_id, decision: 'approve' })
  const created = afterApprove.flatMap((e) =>
    e.type === 'artifact.updated' && e.kind === 'lineage' ? [e.data.nodes.filter((n) => n.status === 'created').length] : [],
  )
  expect(created.length).toBeGreaterThan(1)
  expect(created).toEqual([...created].sort((a, b) => a - b)) // nodes turn created progressively
  const enable = afterApprove.at(-1)
  expect(enable).toMatchObject({ type: 'gate.opened', gate: 'enable', title: 'Turn on the schedule' })
  if (enable?.type !== 'gate.opened') throw new Error('expected a gate')
  const done = await collect((on) =>
    api.resolveGate(id, enable.gate_id, { decision: 'approve', schedule: 'hourly' }, on, signal()),
  )
  const text = done.flatMap((e) => (e.type === 'message.delta' ? [e.text] : [])).join('')
  expect(text).toBe('Deployed. Next refresh in one hour.')
  expect(done).toContainEqual({ type: 'stage.completed', stage: 'schedule', summary: 'Schedule on: hourly' })
})

test('mock message during open gate does not resolve it', async () => {
  const { api, id } = await toReviewGate()
  const events = await collect((on) => api.sendMessage(id, 'why the warning?', on, signal()))
  const text = events.flatMap((e) => (e.type === 'message.delta' ? [e.text] : [])).join('')
  expect(text).toBe('The review is waiting for your decision. Use the buttons on the card.')
  expect(events.some((e) => e.type === 'gate.resolved' || e.type === 'gate.opened')).toBe(false)
})

test('mock changes loops back to a new review gate', async () => {
  const { api, id, events } = await toReviewGate()
  const review = events.at(-1)
  if (review?.type !== 'gate.opened') throw new Error('expected a gate')
  const again = await collect((on) =>
    api.resolveGate(id, review.gate_id, { decision: 'changes', comment: 'Use net revenue' }, on, signal()),
  )
  expect(again[0]).toEqual({ type: 'gate.resolved', gate_id: review.gate_id, decision: 'changes' })
  expect(again.flatMap((e) => (e.type === 'stage.started' ? [e.stage] : []))).toEqual(['sql', 'tests', 'review'])
  const next = again.at(-1)
  expect(next).toMatchObject({ type: 'gate.opened', gate: 'review' })
  expect(next?.type === 'gate.opened' && next.gate_id).not.toBe(review.gate_id)
})

test('mock rejects a decision for a gate that is not open', async () => {
  const { api, id } = await toReviewGate()
  await expect(api.resolveGate(id, 'old', { decision: 'approve' }, () => {}, signal())).rejects.toMatchObject({
    status: 409,
  })
})

test('mock stops emitting when aborted', async () => {
  const api = mockThreadsApi(5)
  const { id } = await api.createThread({ provider: 'groq', connection_id: 'c1' })
  const controller = new AbortController()
  const events: BuildEvent[] = []
  const done = api.sendMessage(id, 'x', (e) => {
    events.push(e)
    if (events.length === 3) controller.abort()
  }, controller.signal)
  await done
  expect(events).toHaveLength(3)
})
