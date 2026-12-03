import { vi } from 'vitest'

type Handler = (init: RequestInit | undefined) => Response | Promise<Response>

export function json(body: unknown, status = 200): Response {
  return new Response(status === 204 ? null : JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  })
}

/**
 * Stub global fetch with handlers keyed "METHOD /api/path". Unmatched requests fail the test.
 * Returns the mock so tests can inspect calls.
 */
export function stubFetch(routes: Record<string, Handler>) {
  const mock = vi.fn<typeof fetch>(async (input, init) => {
    const url = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url
    const key = `${(init?.method ?? 'GET').toUpperCase()} ${url}`
    const handler = routes[key]
    if (!handler) throw new Error(`Unexpected request: ${key}`)
    return handler(init)
  })
  vi.stubGlobal('fetch', mock)
  return mock
}

/** Every request rejects the way a browser does when the server is unreachable. */
export function stubFetchDown() {
  const mock = vi.fn<typeof fetch>(async () => {
    throw new TypeError('Failed to fetch')
  })
  vi.stubGlobal('fetch', mock)
  return mock
}
