import { expect, test } from 'vitest'
import { SERVICE_DOWN } from '../api/http'
import { json, stubFetch, stubFetchDown } from '../test/fetch'
import type { BuildEvent } from './contract'
import { httpThreadsApi } from './httpThreadsApi'

function sse(text: string): Response {
  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(new TextEncoder().encode(text))
      controller.close()
    },
  })
  return new Response(body, { status: 200, headers: { 'Content-Type': 'text/event-stream' } })
}

test('createThread posts provider and connection', async () => {
  const fetch = stubFetch({ 'POST /api/threads': () => json({ id: 'th1' }, 201) })
  await expect(httpThreadsApi.createThread({ provider: 'groq', connection_id: 'c1' })).resolves.toEqual({ id: 'th1' })
  expect(fetch.mock.calls[0]?.[1]?.body).toBe('{"provider":"groq","connection_id":"c1"}')
})

test('http transport parses SSE events', async () => {
  const fetch = stubFetch({
    'POST /api/threads/th1/messages': () =>
      sse(
        'event: stage.started\ndata: {"stage":"sources"}\n\n' +
          'event: message.delta\ndata: {"message_id":"m1","text":"Hi"}\n\n' +
          'event: unknown.thing\ndata: {}\n\n' +
          'event: message.done\ndata: {"message_id":"m1"}\n\n',
      ),
  })
  const events: BuildEvent[] = []
  await httpThreadsApi.sendMessage('th1', 'hello', (e) => events.push(e), new AbortController().signal)
  expect(events).toEqual([
    { type: 'stage.started', stage: 'sources' },
    { type: 'message.delta', message_id: 'm1', text: 'Hi' },
    { type: 'message.done', message_id: 'm1' },
  ])
  expect(fetch.mock.calls[0]?.[1]?.body).toBe('{"text":"hello"}')
})

test('resolveGate posts the decision to the gate URL', async () => {
  const fetch = stubFetch({
    'POST /api/threads/th1/gates/g1': () => sse('event: gate.resolved\ndata: {"gate_id":"g1","decision":"approve"}\n\n'),
  })
  const events: BuildEvent[] = []
  await httpThreadsApi.resolveGate('th1', 'g1', { decision: 'approve', schedule: 'daily' }, (e) => events.push(e), new AbortController().signal)
  expect(events).toEqual([{ type: 'gate.resolved', gate_id: 'g1', decision: 'approve' }])
  expect(fetch.mock.calls[0]?.[1]?.body).toBe('{"decision":"approve","schedule":"daily"}')
})

test('http transport rejects with ApiError on 404', async () => {
  stubFetch({ 'POST /api/threads/nope/messages': () => json({ detail: 'Thread not found.' }, 404) })
  await expect(
    httpThreadsApi.sendMessage('nope', 'x', () => {}, new AbortController().signal),
  ).rejects.toMatchObject({ status: 404, message: 'Thread not found.' })
})

test('http transport maps an unreachable server to the service-down sentence', async () => {
  stubFetchDown()
  await expect(
    httpThreadsApi.sendMessage('th1', 'x', () => {}, new AbortController().signal),
  ).rejects.toMatchObject({ status: 0, message: SERVICE_DOWN })
})
