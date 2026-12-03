import { useState } from 'react'
import { Switch } from 'radix-ui'
import { useTestConnection, useUpdateConnection, type Connection } from '../api/connections'
import { ApiError } from '../api/http'
import { Button } from '../ui/Button'
import { Pill } from '../ui/Pill'

function firstLine(text: string | null): string {
  return (text ?? '').split('\n')[0]?.trim() ?? ''
}

function TestResult({ test }: { test: ReturnType<typeof useTestConnection> }) {
  if (test.isPending) return <Pill tone="run">Testing…</Pill>
  if (test.error) return <Pill tone="fail">{test.error.message}</Pill>
  if (!test.data) return null
  return test.data.ok ? (
    <Pill tone="pass">
      Connected{test.data.server_version ? ` · ${firstLine(test.data.server_version)}` : ''}
    </Pill>
  ) : (
    <Pill tone="fail">{test.data.message}</Pill>
  )
}

export function ConnectionRow({ connection, onEdit }: { connection: Connection; onEdit: () => void }) {
  const update = useUpdateConnection()
  const test = useTestConnection()
  const [optimistic, setOptimistic] = useState<boolean | null>(null)
  const [toggleError, setToggleError] = useState<string | null>(null)
  const { config } = connection
  const checked = optimistic ?? connection.send_sample_rows

  function toggle(next: boolean) {
    setOptimistic(next)
    setToggleError(null)
    update.mutate(
      { id: connection.id, patch: { send_sample_rows: next } },
      {
        onError: (err) => setToggleError(err instanceof ApiError ? err.message : 'Could not save. Try again.'),
        onSettled: () => setOptimistic(null),
      },
    )
  }

  const switchId = `sample-${connection.id}`
  return (
    <tr className="border-t border-light-grey align-top">
      <td className="max-w-56 py-3 pr-4">
        <div className="truncate font-medium" title={connection.name}>
          {connection.name}
        </div>
        <div className="text-xs text-grey">SQL Server</div>
      </td>
      <td className="py-3 pr-4">
        <div className="truncate" title={`${config.target_database}.${config.target_schema}`}>
          {`${config.target_database}.${config.target_schema}`}
        </div>
        <div className="text-xs text-grey">Scratch: {config.scratch_schema}</div>
      </td>
      <td className="max-w-64 py-3 pr-4">
        <div className="truncate" title={config.source_databases.join(', ')}>
          {config.source_databases.length > 0 ? config.source_databases.join(', ') : <span className="text-grey">None</span>}
        </div>
      </td>
      <td className="py-3 pr-4">
        <div className="flex items-center gap-2">
          <Switch.Root
            id={switchId}
            checked={checked}
            onCheckedChange={toggle}
            aria-label="Send sample rows to the model"
            className="relative h-5 w-9 shrink-0 rounded-full bg-light-grey transition-colors duration-[var(--ease-ui)] data-[state=checked]:bg-purple"
          >
            <Switch.Thumb className="block size-4 translate-x-0.5 rounded-full bg-white transition-transform duration-[var(--ease-ui)] data-[state=checked]:translate-x-[18px]" />
          </Switch.Root>
          <label htmlFor={switchId} className="text-xs font-normal text-grey">
            {checked ? 'On' : 'Off'}
          </label>
        </div>
        {toggleError && <p className="mt-1 text-xs">{toggleError}</p>}
      </td>
      <td className="py-3">
        <div className="flex flex-wrap items-center gap-2">
          <Button variant="ghost" onClick={() => test.mutate(connection.id)} disabled={test.isPending}>
            Test connection
          </Button>
          <Button variant="quiet" onClick={onEdit} aria-label={`Edit ${connection.name}`}>
            Edit
          </Button>
        </div>
        <div className="mt-2 max-w-80">
          <TestResult test={test} />
        </div>
      </td>
    </tr>
  )
}
