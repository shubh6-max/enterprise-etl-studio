import { useState } from 'react'
import { Dialog } from 'radix-ui'
import { useConnections, type Connection } from '../api/connections'
import { Button } from '../ui/Button'
import { ConnectionForm } from './ConnectionForm'
import { ConnectionRow } from './ConnectionRow'

type Editing = { mode: 'add' } | { mode: 'edit'; connection: Connection } | null

export function SourcesScreen() {
  const connections = useConnections()
  const [editing, setEditing] = useState<Editing>(null)

  return (
    <section className="mx-auto max-w-6xl p-10">
      <div className="flex items-center justify-between gap-4">
        <div>
          <h1 className="font-display text-2xl font-light">Data sources</h1>
          <p className="mt-1 text-grey">Databases the studio reads from, and the target it builds into.</p>
        </div>
        <Button onClick={() => setEditing({ mode: 'add' })}>Add data source</Button>
      </div>

      <div className="mt-8">
        {connections.isPending && <p className="text-grey">Loading data sources…</p>}
        {connections.error && (
          <div role="alert" className="flex items-center gap-3 rounded-lg bg-light-pink px-4 py-3">
            <span>{connections.error.message}</span>
            <Button variant="ghost" onClick={() => void connections.refetch()}>
              Try again
            </Button>
          </div>
        )}
        {connections.data?.length === 0 && (
          <p className="text-grey">No data sources yet. Add one to start building pipelines.</p>
        )}
        {connections.data && connections.data.length > 0 && (
          <table className="w-full table-fixed text-left text-sm">
            <thead className="font-display text-xs text-grey">
              <tr>
                <th className="pb-2 font-medium">Name</th>
                <th className="pb-2 font-medium">Target</th>
                <th className="pb-2 font-medium">Sources</th>
                <th className="pb-2 font-medium">Sample rows</th>
                <th className="w-72 pb-2 font-medium">Actions</th>
              </tr>
            </thead>
            <tbody>
              {connections.data.map((c) => (
                <ConnectionRow key={c.id} connection={c} onEdit={() => setEditing({ mode: 'edit', connection: c })} />
              ))}
            </tbody>
          </table>
        )}
      </div>

      <Dialog.Root open={editing !== null} onOpenChange={(open) => !open && setEditing(null)}>
        <Dialog.Portal>
          <Dialog.Overlay className="fixed inset-0 bg-purple/30" />
          <Dialog.Content className="fixed top-1/2 left-1/2 max-h-[90vh] w-[min(520px,92vw)] -translate-x-1/2 -translate-y-1/2 overflow-auto rounded-xl bg-white p-6 text-purple shadow-xl">
            {editing && (
              <ConnectionForm
                key={editing.mode === 'edit' ? editing.connection.id : 'add'}
                connection={editing.mode === 'edit' ? editing.connection : undefined}
                onDone={() => setEditing(null)}
              />
            )}
          </Dialog.Content>
        </Dialog.Portal>
      </Dialog.Root>
    </section>
  )
}
