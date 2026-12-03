import { expect, test } from 'vitest'
import { json, stubFetch, stubFetchDown } from '../test/fetch'
import { ApiError, SERVICE_DOWN, apiFetch, apiFieldErrors } from './http'

test('apiFetch maps network failure to a plain sentence', async () => {
  stubFetchDown()
  await expect(apiFetch('/health')).rejects.toMatchObject({ status: 0, message: SERVICE_DOWN })
})

test('apiFetch prefixes /api, sends JSON and parses the reply', async () => {
  const fetch = stubFetch({ 'POST /api/connections': () => json({ id: '1' }, 201) })
  await expect(apiFetch('/connections', { method: 'POST', json: { name: 'x' } })).resolves.toEqual({ id: '1' })
  const init = fetch.mock.calls[0]?.[1]
  expect(init?.body).toBe('{"name":"x"}')
  expect(new Headers(init?.headers).get('Content-Type')).toBe('application/json')
})

test('204 resolves to undefined', async () => {
  stubFetch({ 'GET /api/x': () => new Response(null, { status: 204 }) })
  await expect(apiFetch('/x')).resolves.toBeUndefined()
})

test('409 detail becomes the message', async () => {
  stubFetch({ 'POST /api/connections': () => json({ detail: 'A connection with this name already exists.' }, 409) })
  await expect(apiFetch('/connections', { method: 'POST', json: {} })).rejects.toMatchObject({
    status: 409,
    message: 'A connection with this name already exists.',
  })
})

test('422 first msg without Value error prefix', async () => {
  stubFetch({
    'POST /api/connections': () =>
      json(
        {
          detail: [
            {
              loc: ['body', 'config'],
              msg: 'Value error, The scratch schema must be different from the target schema.',
              type: 'value_error',
            },
          ],
        },
        422,
      ),
  })
  await expect(apiFetch('/connections', { method: 'POST', json: {} })).rejects.toMatchObject({
    status: 422,
    message: 'The scratch schema must be different from the target schema.',
  })
})

test('unexpected status gives a generic sentence', async () => {
  stubFetch({ 'GET /api/x': () => new Response('<html>boom</html>', { status: 500 }) })
  await expect(apiFetch('/x')).rejects.toMatchObject({
    status: 500,
    message: 'Something went wrong (HTTP 500). Try again.',
  })
})

test('apiFieldErrors keys by last loc', () => {
  const err = new ApiError(422, 'x', [
    { loc: ['body', 'config', 'dsn_env'], msg: 'Enter the name of an environment variable, not the connection string itself.' },
    { loc: ['body', 'name'], msg: 'Value error, name can\'t be empty.' },
  ])
  expect(apiFieldErrors(err)).toEqual({
    dsn_env: 'Enter the name of an environment variable, not the connection string itself.',
    name: "name can't be empty.",
  })
})

test('apiFieldErrors is empty for non-422', () => {
  expect(apiFieldErrors(new ApiError(409, 'dup'))).toEqual({})
})
