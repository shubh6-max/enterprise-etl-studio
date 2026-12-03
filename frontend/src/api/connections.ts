import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { apiFetch } from './http'

export interface SqlServerConfig {
  dsn_env: string
  target_database: string
  target_schema: string
  scratch_schema: string
  source_databases: string[]
  file_folder: string | null
}

export interface Connection {
  id: string
  name: string
  kind: 'sqlserver'
  config: SqlServerConfig
  send_sample_rows: boolean
  created_by: string
  created_at: string
}

export interface ConnectionInput {
  name: string
  kind: 'sqlserver'
  config: Omit<SqlServerConfig, 'file_folder'> & { file_folder?: string | null }
  send_sample_rows?: boolean
}

export interface ConnectionCheck {
  ok: boolean
  message: string
  server_version: string | null
}

const KEY = ['connections'] as const

export function useConnections() {
  return useQuery({ queryKey: KEY, queryFn: () => apiFetch<Connection[]>('/connections') })
}

export function useCreateConnection() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (input: ConnectionInput) => apiFetch<Connection>('/connections', { method: 'POST', json: input }),
    onSuccess: () => client.invalidateQueries({ queryKey: KEY }),
  })
}

export function useUpdateConnection() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: ({ id, patch }: { id: string; patch: Partial<ConnectionInput> }) =>
      apiFetch<Connection>(`/connections/${encodeURIComponent(id)}`, { method: 'PATCH', json: patch }),
    onSuccess: () => client.invalidateQueries({ queryKey: KEY }),
  })
}

export function useTestConnection() {
  return useMutation({
    mutationFn: (id: string) =>
      apiFetch<ConnectionCheck>(`/connections/${encodeURIComponent(id)}/test`, { method: 'POST' }),
  })
}
