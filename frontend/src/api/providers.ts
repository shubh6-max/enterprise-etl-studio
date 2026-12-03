import { useQuery } from '@tanstack/react-query'
import { apiFetch } from './http'

export interface ProviderInfo {
  name: 'azure_openai' | 'groq'
  label: string
  configured: boolean
  missing: string[]
}

export function useProviders() {
  return useQuery({ queryKey: ['llm-providers'], queryFn: () => apiFetch<ProviderInfo[]>('/llm/providers') })
}
