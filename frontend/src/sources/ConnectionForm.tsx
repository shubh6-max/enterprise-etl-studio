import { useState, type FormEvent } from 'react'
import { Dialog } from 'radix-ui'
import { useCreateConnection, useUpdateConnection, type Connection, type ConnectionInput } from '../api/connections'
import { ApiError, apiFieldErrors } from '../api/http'
import { Button } from '../ui/Button'

const ENV_NAME = /^[A-Z_][A-Z0-9_]*$/
export const DSN_HINT = 'Enter the name of an environment variable, not the connection string itself.'

type Field = 'name' | 'dsn_env' | 'target_database' | 'target_schema' | 'scratch_schema' | 'source_databases' | 'file_folder'

const LABELS: Record<Field, string> = {
  name: 'Name',
  dsn_env: 'Connection string variable',
  target_database: 'Target database',
  target_schema: 'Target schema',
  scratch_schema: 'Scratch schema',
  source_databases: 'Source databases',
  file_folder: 'File folder (optional)',
}

const HINTS: Partial<Record<Field, string>> = {
  dsn_env:
    'The name of the environment variable that holds the connection string, for example ETL_SQLSERVER_DSN. Never paste the connection string itself.',
  source_databases: 'Comma-separated. These are read-only.',
  scratch_schema: 'Where drafts and tests are built before you approve them.',
}

function initialValues(conn?: Connection): Record<Field, string> {
  return {
    name: conn?.name ?? '',
    dsn_env: conn?.config.dsn_env ?? '',
    target_database: conn?.config.target_database ?? '',
    target_schema: conn?.config.target_schema ?? 'etl',
    scratch_schema: conn?.config.scratch_schema ?? 'scratch',
    source_databases: conn?.config.source_databases.join(', ') ?? '',
    file_folder: conn?.config.file_folder ?? '',
  }
}

function validate(v: Record<Field, string>): Partial<Record<Field, string>> {
  const errors: Partial<Record<Field, string>> = {}
  if (!v.name.trim()) errors.name = 'Enter a name.'
  if (!ENV_NAME.test(v.dsn_env.trim())) errors.dsn_env = DSN_HINT
  if (!v.target_database.trim()) errors.target_database = 'Enter the target database.'
  if (!v.target_schema.trim()) errors.target_schema = 'Enter the target schema.'
  if (!v.scratch_schema.trim()) errors.scratch_schema = 'Enter the scratch schema.'
  return errors
}

function toInput(v: Record<Field, string>): ConnectionInput {
  return {
    name: v.name.trim(),
    kind: 'sqlserver',
    config: {
      dsn_env: v.dsn_env.trim(),
      target_database: v.target_database.trim(),
      target_schema: v.target_schema.trim(),
      scratch_schema: v.scratch_schema.trim(),
      source_databases: v.source_databases.split(',').map((s) => s.trim()).filter(Boolean),
      file_folder: v.file_folder.trim() || null,
    },
  }
}

/** Add or edit a data source. Rendered inside an open Radix Dialog. */
export function ConnectionForm({ connection, onDone }: { connection?: Connection; onDone: () => void }) {
  const [values, setValues] = useState(() => initialValues(connection))
  const [errors, setErrors] = useState<Partial<Record<Field, string>>>({})
  const [formError, setFormError] = useState<string | null>(null)
  const create = useCreateConnection()
  const update = useUpdateConnection()
  const pending = create.isPending || update.isPending

  async function submit(event: FormEvent) {
    event.preventDefault()
    const found = validate(values)
    setErrors(found)
    setFormError(null)
    if (Object.keys(found).length > 0) return
    const input = toInput(values)
    try {
      if (connection) {
        await update.mutateAsync({ id: connection.id, patch: { name: input.name, config: input.config } })
      } else {
        await create.mutateAsync({ ...input, send_sample_rows: true })
      }
      onDone()
    } catch (err) {
      const apiErr = err instanceof ApiError ? err : new ApiError(0, 'Something went wrong. Try again.')
      const fields = apiFieldErrors(apiErr)
      const known = Object.fromEntries(Object.entries(fields).filter(([k]) => k in LABELS))
      setErrors(known)
      if (Object.keys(known).length === 0) setFormError(apiErr.message)
    }
  }

  return (
    <form onSubmit={submit} noValidate className="flex flex-col gap-3">
      <Dialog.Title className="font-display text-xl font-light">
        {connection ? 'Edit data source' : 'Add data source'}
      </Dialog.Title>
      <Dialog.Description className="text-sm text-grey">
        A SQL Server database the studio reads from and builds into.
      </Dialog.Description>
      {formError && (
        <p role="alert" className="rounded-lg bg-light-pink px-3 py-2 text-sm">
          {formError}
        </p>
      )}
      {(Object.keys(LABELS) as Field[]).map((field) => {
        const id = `conn-${field}`
        const hintId = `${id}-hint`
        const errorId = `${id}-error`
        return (
          <div key={field} className="flex flex-col gap-1">
            <label htmlFor={id} className="text-[13px] font-medium">
              {LABELS[field]}
            </label>
            <input
              id={id}
              value={values[field]}
              onChange={(e) => setValues((v) => ({ ...v, [field]: e.target.value }))}
              aria-invalid={errors[field] ? true : undefined}
              aria-describedby={[HINTS[field] ? hintId : '', errors[field] ? errorId : ''].join(' ').trim() || undefined}
              autoComplete="off"
              spellCheck={false}
              className="rounded-lg border border-light-grey px-3 py-1.5 aria-invalid:border-pink"
            />
            {HINTS[field] && (
              <span id={hintId} className="text-xs text-grey">
                {HINTS[field]}
              </span>
            )}
            {errors[field] && (
              <span id={errorId} className="text-xs text-purple">
                <span aria-hidden="true" className="mr-1 inline-block size-2 rounded-full bg-pink" />
                {errors[field]}
              </span>
            )}
          </div>
        )
      })}
      <div className="mt-2 flex gap-2">
        <Button type="submit" disabled={pending}>
          Save data source
        </Button>
        <Dialog.Close asChild>
          <Button variant="ghost">Cancel</Button>
        </Dialog.Close>
      </div>
    </form>
  )
}
