import { Link } from 'react-router'
import type { Connection } from '../api/connections'
import type { ProviderInfo } from '../api/providers'

export interface PickerState {
  providers: ProviderInfo[] | undefined
  connections: Connection[] | undefined
  provider: ProviderInfo['name'] | ''
  connectionId: string
  setProvider: (p: ProviderInfo['name']) => void
  setConnectionId: (id: string) => void
}

/** Title plus per-thread provider and target pickers; locked to text once the build starts. */
export function ConversationHeader({
  title,
  started,
  mock,
  pickers,
  blocker,
}: {
  title: string
  started: boolean
  mock: boolean
  pickers: PickerState
  blocker: string | null
}) {
  const { providers, connections, provider, connectionId } = pickers
  const providerLabel = providers?.find((p) => p.name === provider)?.label ?? ''
  const connectionName = connections?.find((c) => c.id === connectionId)?.name ?? ''
  const unconfigured = mock ? [] : (providers ?? []).filter((p) => !p.configured)

  return (
    <header className="border-b border-light-grey px-5 pt-4 pb-3">
      <h1 className="truncate font-display text-xl font-light" title={title}>
        {title}
      </h1>
      {mock && (
        <p className="mt-2 rounded-lg bg-light-brown px-3 py-1.5 text-xs">
          Demo mode: the build conversation is simulated. No model or database is called.
        </p>
      )}
      {started ? (
        <p className="mt-1 truncate text-xs text-grey">{`${providerLabel} · ${connectionName}`}</p>
      ) : (
        <div className="mt-2 flex flex-wrap gap-3 text-sm">
          <label className="flex items-center gap-2 font-sans text-xs text-grey">
            LLM provider
            <select
              value={provider}
              onChange={(e) => pickers.setProvider(e.target.value as ProviderInfo['name'])}
              className="rounded-lg border border-light-grey bg-white px-2 py-1 text-sm text-purple"
            >
              {(providers ?? []).map((p) => (
                <option key={p.name} value={p.name} disabled={!mock && !p.configured}>
                  {p.label}
                </option>
              ))}
            </select>
          </label>
          <label className="flex items-center gap-2 font-sans text-xs text-grey">
            Target
            <select
              value={connectionId}
              onChange={(e) => pickers.setConnectionId(e.target.value)}
              className="max-w-48 rounded-lg border border-light-grey bg-white px-2 py-1 text-sm text-purple"
            >
              {(connections ?? []).map((c) => (
                <option key={c.id} value={c.id}>
                  {c.name}
                </option>
              ))}
            </select>
          </label>
        </div>
      )}
      {!started && unconfigured.length > 0 && (
        <ul className="mt-2 text-xs text-grey">
          {unconfigured.map((p) => (
            <li key={p.name}>{`${p.label} isn't configured. Set ${p.missing.join(', ')}.`}</li>
          ))}
        </ul>
      )}
      {!started && blocker && (
        <p className="mt-2 text-sm">
          {blocker}
          {blocker === 'Add a data source first.' && (
            <>
              {' '}
              <Link to="/sources" className="font-display font-medium underline underline-offset-2">
                Go to Data sources
              </Link>
            </>
          )}
        </p>
      )}
    </header>
  )
}
