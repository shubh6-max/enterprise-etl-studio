import { QueryClientProvider } from '@tanstack/react-query'
import { act, renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { expect, test } from 'vitest'
import { json, stubFetch } from '../test/fetch'
import { testQueryClient } from '../test/render'
import { useConnections, useCreateConnection, useTestConnection, useUpdateConnection } from './connections'
import { useProviders } from './providers'

const CONN = {
  id: 'c1',
  name: 'local',
  kind: 'sqlserver',
  config: {
    dsn_env: 'ETL_SQLSERVER_DSN',
    target_database: 'ETL_STUDIO',
    target_schema: 'etl',
    scratch_schema: 'scratch',
    source_databases: ['SalesDemo'],
    file_folder: null,
  },
  send_sample_rows: true,
  created_by: 'u',
  created_at: '2026-12-03T10:00:00+00:00',
}

function wrapper() {
  const client = testQueryClient()
  return ({ children }: { children: ReactNode }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>
}

test('useConnections loads the list', async () => {
  stubFetch({ 'GET /api/connections': () => json([CONN]) })
  const { result } = renderHook(() => useConnections(), { wrapper: wrapper() })
  await waitFor(() => expect(result.current.data).toEqual([CONN]))
})

test('useCreateConnection invalidates the list', async () => {
  let listCalls = 0
  stubFetch({
    'GET /api/connections': () => json(listCalls++ === 0 ? [] : [CONN]),
    'POST /api/connections': () => json(CONN, 201),
  })
  const Wrapper = wrapper()
  const { result } = renderHook(() => ({ list: useConnections(), create: useCreateConnection() }), { wrapper: Wrapper })
  await waitFor(() => expect(result.current.list.data).toEqual([]))
  await act(() =>
    result.current.create.mutateAsync({ name: 'local', kind: 'sqlserver', config: CONN.config }),
  )
  await waitFor(() => expect(result.current.list.data).toEqual([CONN]))
})

test('useUpdateConnection patches by id', async () => {
  const fetch = stubFetch({ 'PATCH /api/connections/c1': () => json({ ...CONN, send_sample_rows: false }) })
  const { result } = renderHook(() => useUpdateConnection(), { wrapper: wrapper() })
  await act(() => result.current.mutateAsync({ id: 'c1', patch: { send_sample_rows: false } }))
  expect(fetch.mock.calls[0]?.[1]?.body).toBe('{"send_sample_rows":false}')
})

test('useTestConnection returns the check', async () => {
  const check = { ok: false, message: 'Could not connect.', server_version: null }
  stubFetch({ 'POST /api/connections/c1/test': () => json(check) })
  const { result } = renderHook(() => useTestConnection(), { wrapper: wrapper() })
  await act(async () => {
    await expect(result.current.mutateAsync('c1')).resolves.toEqual(check)
  })
})

test('useProviders loads providers', async () => {
  const providers = [{ name: 'groq', label: 'Groq', configured: false, missing: ['ETL_GROQ_API_KEY'] }]
  stubFetch({ 'GET /api/llm/providers': () => json(providers) })
  const { result } = renderHook(() => useProviders(), { wrapper: wrapper() })
  await waitFor(() => expect(result.current.data).toEqual(providers))
})
