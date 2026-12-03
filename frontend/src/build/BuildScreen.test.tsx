import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { expect, test, vi } from 'vitest'
import { ApiError } from '../api/http'
import { json, stubFetch } from '../test/fetch'
import { withProviders } from '../test/render'
import { BuildScreen } from './BuildScreen'
import { mockThreadsApi } from './mock/mockThreadsApi'
import { ThreadsApiProvider } from './ThreadsApiContext'
import type { ThreadsApi } from './threadsApi'

const CONN = {
  id: 'c1',
  name: 'local',
  kind: 'sqlserver',
  config: {
    dsn_env: 'ETL_SQLSERVER_DSN',
    target_database: 'ETL_STUDIO',
    target_schema: 'etl',
    scratch_schema: 'scratch',
    source_databases: [],
    file_folder: null,
  },
  send_sample_rows: true,
  created_by: 'u',
  created_at: '2026-12-03T10:00:00+00:00',
}
const GROQ_OK = { name: 'groq', label: 'Groq', configured: true, missing: [] }
const GROQ_MISSING = { name: 'groq', label: 'Groq', configured: false, missing: ['ETL_GROQ_API_KEY', 'ETL_GROQ_MODEL'] }
const AZURE_MISSING = {
  name: 'azure_openai',
  label: 'Azure OpenAI',
  configured: false,
  missing: ['ETL_AZURE_OPENAI_ENDPOINT'],
}

function setup({
  api = mockThreadsApi(0),
  mock = false,
  connections = [CONN] as unknown[],
  providers = [AZURE_MISSING, GROQ_OK] as unknown[],
}: { api?: ThreadsApi; mock?: boolean; connections?: unknown[]; providers?: unknown[] } = {}) {
  stubFetch({
    'GET /api/connections': () => json(connections),
    'GET /api/llm/providers': () => json(providers),
  })
  const user = userEvent.setup()
  withProviders(
    <ThreadsApiProvider api={api} mock={mock}>
      <BuildScreen />
    </ThreadsApiProvider>,
  )
  return { user, api }
}

const composer = () => screen.getByRole('textbox', { name: 'Message' })

async function startBuild(user: ReturnType<typeof userEvent.setup>) {
  await waitFor(() => expect(composer()).toBeEnabled())
  await user.type(composer(), 'Monthly revenue by region{Enter}')
  return screen.findByRole('heading', { name: 'Ready to deploy' })
}

test('start disabled without connection', async () => {
  setup({ connections: [] })
  expect(await screen.findByText('Add a data source first.')).toBeVisible()
  expect(screen.getByRole('link', { name: 'Go to Data sources' })).toHaveAttribute('href', '/sources')
  expect(composer()).toBeDisabled()
})

test('unconfigured provider lists missing vars', async () => {
  setup({ providers: [AZURE_MISSING, GROQ_MISSING] })
  expect(await screen.findByText("Groq isn't configured. Set ETL_GROQ_API_KEY, ETL_GROQ_MODEL.")).toBeVisible()
  expect(screen.getByText('Configure an LLM provider in the backend .env, then reload.')).toBeVisible()
  expect(composer()).toBeDisabled()
  expect(screen.getByRole('option', { name: 'Groq' })).toBeDisabled()
})

test('defaults to the first configured provider', async () => {
  setup()
  await waitFor(() => expect(screen.getByRole('combobox', { name: 'LLM provider' })).toHaveValue('groq'))
  expect(screen.getByRole('combobox', { name: 'Target' })).toHaveValue('c1')
})

test('demo mode allows any provider and says nothing real is called', async () => {
  setup({ mock: true, providers: [AZURE_MISSING, GROQ_MISSING] })
  expect(
    await screen.findByText('Demo mode: the build conversation is simulated. No model or database is called.'),
  ).toBeVisible()
  await waitFor(() => expect(composer()).toBeEnabled())
})

test('first message streams to the review gate', async () => {
  const { user } = setup()
  const gate = await startBuild(user)
  const card = gate.closest('section')
  if (!card) throw new Error('gate card missing')
  expect(within(card).getByText('Creates 3 tables in ETL_STUDIO.etl. Nothing has been written yet.')).toBeVisible()
  expect(within(card).getByText('etl.fct_revenue_by_region')).toBeVisible()
  expect(screen.getByText('Monthly revenue by region', { selector: 'p' })).toBeVisible()
  expect(screen.getByRole('heading', { level: 1, name: 'Monthly revenue by region' })).toBeVisible()
  expect(screen.getByText('Groq · local')).toBeVisible()
  expect(composer()).toBeEnabled()
  expect(composer()).toHaveAttribute('placeholder', 'Ask about this pipeline')
})

test('approve sends one decision on double click', async () => {
  const api = mockThreadsApi(0)
  const resolveGate = vi.spyOn(api, 'resolveGate')
  const { user } = setup({ api })
  await startBuild(user)
  await user.dblClick(screen.getByRole('button', { name: 'Approve and deploy' }))
  expect(await screen.findByRole('heading', { name: 'Turn on the schedule' })).toBeVisible()
  expect(resolveGate).toHaveBeenCalledTimes(1)
  expect(screen.queryByRole('button', { name: 'Approve and deploy' })).not.toBeInTheDocument()
  expect(screen.getByText('Approved.')).toBeVisible()
})

test('gate is fully keyboard operable', async () => {
  const { user } = setup()
  await startBuild(user)
  const approve = screen.getByRole('button', { name: 'Approve and deploy' })
  while (document.activeElement !== approve) await user.tab()
  await user.keyboard('{Enter}')
  await screen.findByRole('heading', { name: 'Turn on the schedule' })
  const hourly = screen.getByRole('radio', { name: 'Every hour' })
  while (document.activeElement !== hourly) await user.tab()
  await user.keyboard('{ArrowDown}')
  expect(screen.getByRole('radio', { name: 'Every day at 06:00' })).toBeChecked()
  const turnOn = screen.getByRole('button', { name: 'Turn on schedule' })
  while (document.activeElement !== turnOn) await user.tab()
  await user.keyboard(' ')
  expect(await screen.findByText('Deployed. Next refresh tomorrow at 06:00.')).toBeVisible()
  expect(screen.getByText('Schedule on: daily.')).toBeVisible()
})

test('request changes requires a comment', async () => {
  const api = mockThreadsApi(0)
  const resolveGate = vi.spyOn(api, 'resolveGate')
  const { user } = setup({ api })
  await startBuild(user)
  await user.click(screen.getByRole('button', { name: 'Request changes' }))
  await user.click(screen.getByRole('button', { name: 'Send changes' }))
  expect(screen.getByText('Describe what should change.')).toBeVisible()
  expect(resolveGate).not.toHaveBeenCalled()
  await user.type(screen.getByRole('textbox', { name: 'What should change?' }), 'Use net revenue')
  await user.click(screen.getByRole('button', { name: 'Send changes' }))
  expect(await screen.findByText('Changes requested.')).toBeVisible()
  expect(resolveGate).toHaveBeenCalledWith(
    'mock-1',
    'review-1',
    { decision: 'changes', comment: 'Use net revenue' },
    expect.any(Function),
    expect.any(AbortSignal),
  )
  expect(await screen.findAllByRole('heading', { name: 'Ready to deploy' })).toHaveLength(1)
})

test('message during open gate keeps the gate open', async () => {
  const { user } = setup()
  await startBuild(user)
  await user.type(composer(), 'why the warning?{Enter}')
  expect(await screen.findByText('The review is waiting for your decision. Use the buttons on the card.')).toBeVisible()
  expect(screen.getByRole('button', { name: 'Approve and deploy' })).toBeEnabled()
})

test('input re-enabled after stream error', async () => {
  const api: ThreadsApi = {
    createThread: async () => ({ id: 't1' }),
    sendMessage: async (_id, _text, onEvent) => {
      onEvent({ type: 'stage.started', stage: 'requirements' })
      onEvent({ type: 'error', message: 'The model provider timed out. Try again.' })
    },
    resolveGate: async () => {},
  }
  const { user } = setup({ api })
  await waitFor(() => expect(composer()).toBeEnabled())
  await user.type(composer(), 'x{Enter}')
  expect(await screen.findByText('The model provider timed out. Try again.')).toBeVisible()
  expect(composer()).toBeEnabled()
})

test('lost stream shows the reconnect sentence', async () => {
  const api: ThreadsApi = {
    createThread: async () => ({ id: 't1' }),
    sendMessage: async (_id, _text, onEvent) => onEvent({ type: 'stage.started', stage: 'requirements' }),
    resolveGate: async () => {},
  }
  const { user } = setup({ api })
  await waitFor(() => expect(composer()).toBeEnabled())
  await user.type(composer(), 'x{Enter}')
  expect(
    await screen.findByText('The connection to the build was lost. Send your message again to continue.'),
  ).toBeVisible()
  expect(composer()).toBeEnabled()
})

test('real backend without the build API explains demo mode', async () => {
  const api: ThreadsApi = {
    createThread: async () => {
      throw new ApiError(404, 'Not Found')
    },
    sendMessage: async () => {},
    resolveGate: async () => {},
  }
  const { user } = setup({ api })
  await waitFor(() => expect(composer()).toBeEnabled())
  await user.type(composer(), 'x{Enter}')
  expect(
    await screen.findByText(
      "The build service isn't available yet. Run the app in demo mode (npm run dev:mock) to try the build flow.",
    ),
  ).toBeVisible()
})

test('shift+enter adds a newline instead of sending', async () => {
  const api = mockThreadsApi(0)
  const send = vi.spyOn(api, 'sendMessage')
  const { user } = setup({ api })
  await waitFor(() => expect(composer()).toBeEnabled())
  await user.type(composer(), 'line one{Shift>}{Enter}{/Shift}line two')
  expect(composer()).toHaveValue('line one\nline two')
  expect(send).not.toHaveBeenCalled()
})
