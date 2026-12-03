import { Suspense, lazy, useState } from 'react'
import type { Artifacts } from '../../contract'

// Monaco is heavy: load it only when the SQL tab is shown.
const SqlEditor = lazy(() => import('./SqlEditor'))

export function SqlView({ sql }: { sql: Artifacts['sql'] }) {
  const [picked, setPicked] = useState<string | null>(null)
  const selected = sql.models.find((m) => m.name === picked) ?? sql.models[0]

  return (
    <div className="grid h-full min-h-0 grid-cols-[11rem_minmax(0,1fr)] gap-3">
      <div className="flex flex-col gap-1">
        {sql.models.map((m) => (
          <button
            key={m.name}
            type="button"
            aria-pressed={m.name === selected?.name}
            onClick={() => setPicked(m.name)}
            className="truncate rounded-md px-2 py-1 text-left font-mono text-xs aria-pressed:bg-light-grey"
            title={m.name}
          >
            {m.name}
          </button>
        ))}
      </div>
      <div className="min-h-64 rounded-md ring-1 ring-light-grey">
        {selected && (
          <Suspense fallback={<pre className="m-0 overflow-auto p-3 font-mono text-xs">{selected.sql}</pre>}>
            <SqlEditor value={selected.sql} />
          </Suspense>
        )}
      </div>
    </div>
  )
}
