import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { expect, test } from 'vitest'
import type { Connection } from '../api/connections'
import { SERVICE_DOWN } from '../api/http'
import { json, stubFetch } from '../test/fetch'
import { withProviders } from '../test/render'
import { SourcesScreen } from './SourcesScreen'

const CONN: Connection = {
  id: 'c1',
  name: 'local',
  kind: 'sqlserver',
  config: {
    dsn_env: 'ETL_SQLSERVER_DSN',
    target_database: 'ETL_STUDIO',
    target_schema: 'etl',
    scratch_schema: 'scratch',
    source_databases: ['SalesDemo', 'HRDemo'],
    file_folder: null,
  },
  send_sample_rows: true,
  created_by: 'u',
  created_at: '2026-12-03T10:00:00+00:00',
}

const render = () => withProviders(<SourcesScreen />)

async function fillForm(user: ReturnType<typeof userEvent.setup>, values: Record<string, string>) {
  for (const [label, value] of Object.entries(values)) {
    const field = screen.getByLabelText(label)
    await user.clear(field)
    if (value) await user.type(field, value)
  }
}

test('lists connections', async () => {
  stubFetch({ 'GET /api/connections': () => json([CONN]) })
  render()
  expect(await screen.findByText('local')).toBeVisible()
  expect(screen.getByText('ETL_STUDIO.etl')).toBeVisible()
  expect(screen.getByText('SalesDemo, HRDemo')).toBeVisible()
})

test('empty state invites adding one', async () => {
  stubFetch({ 'GET /api/connections': () => json([]) })
  render()
  expect(await screen.findByText('No data sources yet. Add one to start building pipelines.')).toBeVisible()
})

test('shows service-down message and retries', async () => {
  const user = userEvent.setup()
  let up = false
  stubFetch({
    'GET /api/connections': () => {
      if (!up) throw new TypeError('Failed to fetch')
      return json([CONN])
    },
  })
  render()
  expect(await screen.findByText(SERVICE_DOWN)).toBeVisible()
  up = true
  await user.click(screen.getByRole('button', { name: 'Try again' }))
  expect(await screen.findByText('local')).toBeVisible()
})

test('add form creates a data source', async () => {
  const user = userEvent.setup()
  const fetch = stubFetch({
    'GET /api/connections': () => json([]),
    'POST /api/connections': () => json(CONN, 201),
  })
  render()
  await user.click(await screen.findByRole('button', { name: 'Add data source' }))
  await fillForm(user, {
    Name: 'local',
    'Connection string variable': 'ETL_SQLSERVER_DSN',
    'Target database': 'ETL_STUDIO',
    'Source databases': 'SalesDemo, HRDemo',
  })
  await user.click(screen.getByRole('button', { name: 'Save data source' }))
  await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
  const post = fetch.mock.calls.find(([, init]) => init?.method === 'POST')
  expect(JSON.parse(String(post?.[1]?.body))).toEqual({
    name: 'local',
    kind: 'sqlserver',
    config: {
      dsn_env: 'ETL_SQLSERVER_DSN',
      target_database: 'ETL_STUDIO',
      target_schema: 'etl',
      scratch_schema: 'scratch',
      source_databases: ['SalesDemo', 'HRDemo'],
      file_folder: null,
    },
    send_sample_rows: true,
  })
})

test('add form blocks a pasted connection string without echoing it', async () => {
  const user = userEvent.setup()
  const fetch = stubFetch({ 'GET /api/connections': () => json([]) })
  render()
  await user.click(await screen.findByRole('button', { name: 'Add data source' }))
  await fillForm(user, {
    Name: 'local',
    'Connection string variable': 'Server=x;PWD=y',
    'Target database': 'ETL_STUDIO',
  })
  await user.click(screen.getByRole('button', { name: 'Save data source' }))
  const dialog = screen.getByRole('dialog')
  expect(
    within(dialog).getByText('Enter the name of an environment variable, not the connection string itself.'),
  ).toBeVisible()
  expect(fetch.mock.calls.some(([, init]) => init?.method === 'POST')).toBe(false)
  // the secret only lives in the input the user typed it into
  expect(within(dialog).queryByText(/PWD=y/)).not.toBeInTheDocument()
})

test('required fields are checked before sending', async () => {
  const user = userEvent.setup()
  stubFetch({ 'GET /api/connections': () => json([]) })
  render()
  await user.click(await screen.findByRole('button', { name: 'Add data source' }))
  await user.click(screen.getByRole('button', { name: 'Save data source' }))
  expect(screen.getByText('Enter a name.')).toBeVisible()
  expect(screen.getByText('Enter the target database.')).toBeVisible()
})

test('server 409 shows on the form', async () => {
  const user = userEvent.setup()
  stubFetch({
    'GET /api/connections': () => json([CONN]),
    'POST /api/connections': () => json({ detail: 'A connection with this name already exists.' }, 409),
  })
  render()
  await user.click(await screen.findByRole('button', { name: 'Add data source' }))
  await fillForm(user, {
    Name: 'local',
    'Connection string variable': 'ETL_SQLSERVER_DSN',
    'Target database': 'ETL_STUDIO',
  })
  await user.click(screen.getByRole('button', { name: 'Save data source' }))
  expect(await within(screen.getByRole('dialog')).findByText('A connection with this name already exists.')).toBeVisible()
})

test('edit form patches name and config', async () => {
  const user = userEvent.setup()
  const fetch = stubFetch({
    'GET /api/connections': () => json([CONN]),
    'PATCH /api/connections/c1': () => json({ ...CONN, name: 'renamed' }),
  })
  render()
  await user.click(await screen.findByRole('button', { name: 'Edit local' }))
  expect(screen.getByLabelText('Target database')).toHaveValue('ETL_STUDIO')
  await fillForm(user, { Name: 'renamed' })
  await user.click(screen.getByRole('button', { name: 'Save data source' }))
  await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
  const patch = fetch.mock.calls.find(([, init]) => init?.method === 'PATCH')
  expect(JSON.parse(String(patch?.[1]?.body))).toMatchObject({ name: 'renamed', config: { target_database: 'ETL_STUDIO' } })
})

test('sample-rows switch patches and reverts on error', async () => {
  const user = userEvent.setup()
  const fetch = stubFetch({
    'GET /api/connections': () => json([CONN]),
    'PATCH /api/connections/c1': () => json({ detail: 'Connection not found.' }, 404),
  })
  render()
  const toggle = await screen.findByRole('switch', { name: 'Send sample rows to the model' })
  expect(toggle).toBeChecked()
  await user.click(toggle)
  expect(await screen.findByText('Connection not found.')).toBeVisible()
  expect(toggle).toBeChecked()
  const patch = fetch.mock.calls.find(([, init]) => init?.method === 'PATCH')
  expect(patch?.[1]?.body).toBe('{"send_sample_rows":false}')
})

test('connection check shows result pill', async () => {
  const user = userEvent.setup()
  let ok = true
  stubFetch({
    'GET /api/connections': () => json([CONN]),
    'POST /api/connections/c1/test': () =>
      json(
        ok
          ? { ok: true, message: 'Connected.', server_version: 'Microsoft SQL Server 2022\n  (RTM)' }
          : { ok: false, message: 'Set the environment variable ETL_SQLSERVER_DSN to the SQL Server connection string.', server_version: null },
      ),
  })
  render()
  await user.click(await screen.findByRole('button', { name: 'Test connection' }))
  expect(await screen.findByText('Connected · Microsoft SQL Server 2022')).toBeVisible()
  ok = false
  await user.click(screen.getByRole('button', { name: 'Test connection' }))
  expect(
    await screen.findByText('Set the environment variable ETL_SQLSERVER_DSN to the SQL Server connection string.'),
  ).toBeVisible()
})

test('renders hostile names as text', async () => {
  const hostile = '<img src=x onerror=alert(1)>'
  const long = 'x'.repeat(300)
  stubFetch({
    'GET /api/connections': () =>
      json([
        { ...CONN, name: hostile },
        { ...CONN, id: 'c2', name: long },
      ]),
  })
  const { container } = render()
  expect(await screen.findByText(hostile)).toBeVisible()
  expect(container.querySelector('img')).toBeNull()
  const longCell = screen.getByText(long)
  expect(longCell).toHaveAttribute('title', long)
  expect(longCell.className).toContain('truncate')
})
