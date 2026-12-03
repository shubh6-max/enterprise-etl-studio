/** Thin fetch wrapper for the ETL Studio API. Every failure becomes one plain sentence. */

export const SERVICE_DOWN = "Can't reach the ETL Studio service. Start the backend and try again."

export interface ValidationIssue {
  loc: (string | number)[]
  msg: string
}

export class ApiError extends Error {
  readonly status: number
  readonly issues: ValidationIssue[]

  constructor(status: number, message: string, issues: ValidationIssue[] = []) {
    super(message)
    this.name = 'ApiError'
    this.status = status
    this.issues = issues
  }
}

// pydantic prefixes model-validator messages with "Value error, ".
const clean = (msg: string) => msg.replace(/^Value error, /, '')

/** Build an ApiError (one plain sentence) from a non-OK response. */
export async function apiErrorFrom(response: Response): Promise<ApiError> {
  const generic = `Something went wrong (HTTP ${response.status}). Try again.`
  let body: unknown
  try {
    body = await response.json()
  } catch {
    return new ApiError(response.status, generic)
  }
  const detail = (body as { detail?: unknown } | null)?.detail
  if (typeof detail === 'string') return new ApiError(response.status, detail)
  if (Array.isArray(detail) && detail.length > 0) {
    const issues = detail.filter(
      (d): d is ValidationIssue => typeof d?.msg === 'string' && Array.isArray(d?.loc),
    )
    const first = issues[0]
    if (first) return new ApiError(response.status, clean(first.msg), issues)
  }
  return new ApiError(response.status, generic)
}

export async function apiFetch<T>(path: string, init: RequestInit & { json?: unknown } = {}): Promise<T> {
  const { json, ...rest } = init
  const headers = new Headers(rest.headers)
  headers.set('Accept', 'application/json')
  if (json !== undefined) headers.set('Content-Type', 'application/json')
  let response: Response
  try {
    response = await fetch(`/api${path}`, {
      ...rest,
      headers,
      body: json !== undefined ? JSON.stringify(json) : rest.body,
    })
  } catch {
    throw new ApiError(0, SERVICE_DOWN)
  }
  if (!response.ok) throw await apiErrorFrom(response)
  if (response.status === 204) return undefined as T
  return (await response.json()) as T
}

/** 422 issues keyed by field name (last `loc` element), messages cleaned for display. */
export function apiFieldErrors(err: ApiError): Record<string, string> {
  if (err.status !== 422) return {}
  const fields: Record<string, string> = {}
  for (const issue of err.issues) {
    const field = issue.loc.at(-1)
    if (field !== undefined && !(String(field) in fields)) fields[String(field)] = clean(issue.msg)
  }
  return fields
}
