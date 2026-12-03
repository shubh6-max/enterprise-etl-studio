import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { expect, test, vi } from 'vitest'
import { deploy, firstRequest } from '../mock/scenario'
import { buildReducer, initialBuildState, type BuildAction, type BuildState, type Tab } from '../reducer'
import { Workspace } from './Workspace'

vi.mock('./tabs/SqlEditor', () => ({
  default: ({ value }: { value: string }) => <pre data-testid="sql-editor">{value}</pre>,
}))

const reduce = (actions: BuildAction[], from: BuildState = initialBuildState) => actions.reduce(buildReducer, from)
const atReview = () => reduce([{ type: 'user.sent', text: 'x' }, ...firstRequest('g1'), { type: 'stream.closed' }])

function show(state: BuildState, onSelectTab = vi.fn<(tab: Tab) => void>()) {
  render(<Workspace state={state} onSelectTab={onSelectTab} scratchSchema="scratch" />)
  return onSelectTab
}

test('stepper breathes only while working', () => {
  show(reduce([{ type: 'user.sent', text: 'x' }, { type: 'stage.started', stage: 'profile' }]))
  const steps = screen.getByRole('list', { name: 'Lifecycle' })
  const current = within(steps).getByText('Profile').closest('li')
  expect(current).toHaveAttribute('aria-current', 'step')
  expect(current).toHaveAttribute('data-breathing', 'true')
  expect(within(steps).getByText('Sources').closest('li')).toHaveAttribute('data-state', 'done')
  expect(within(steps).getByText('Design').closest('li')).toHaveAttribute('data-state', 'todo')
})

test('stepper stops breathing when the user is needed', () => {
  show(atReview())
  const current = within(screen.getByRole('list', { name: 'Lifecycle' })).getByText('Review').closest('li')
  expect(current).toHaveAttribute('aria-current', 'step')
  expect(current).toHaveAttribute('data-breathing', 'false')
})

test('tabs follow stage and switch freely', async () => {
  const user = userEvent.setup()
  const onSelect = show(atReview())
  expect(screen.getByRole('tab', { name: 'SQL' })).toHaveAttribute('aria-selected', 'true')
  await user.click(screen.getByRole('tab', { name: 'Data' }))
  expect(onSelect).toHaveBeenCalledWith('data')
})

test('empty tab explains when it fills', () => {
  show(reduce([{ type: 'tab.selected', tab: 'profile' }]))
  expect(screen.getByText('Nothing here yet. This fills in when the Profile step runs.')).toBeVisible()
})

test('spec tab shows the agreed goal', () => {
  show(reduce([...firstRequest('g1').slice(0, 8), { type: 'tab.selected', tab: 'spec' }]))
  expect(screen.getByText('One row per region and month')).toBeVisible()
  expect(screen.getByText('Hourly')).toBeVisible()
})

test('sql tab lists models and shows selected sql', async () => {
  const user = userEvent.setup()
  show(atReview())
  const tabPanel = screen.getByRole('tabpanel')
  const models = within(tabPanel).getAllByRole('button')
  expect(models.map((b) => b.textContent)).toEqual(['stg_orders', 'stg_customers', 'fct_revenue_by_region'])
  expect(await screen.findByTestId('sql-editor')).toHaveTextContent('FROM [ETL_STUDIO].[fixture].[orders]')
  await user.click(within(tabPanel).getByRole('button', { name: 'fct_revenue_by_region' }))
  expect(await screen.findByTestId('sql-editor')).toHaveTextContent('GROUP BY')
  expect(within(tabPanel).getByRole('button', { name: 'fct_revenue_by_region' })).toHaveAttribute('aria-pressed', 'true')
})

test('lineage renders created nodes as created', async () => {
  const state = reduce(deploy('g1', 'e1'), atReview())
  show(reduce([{ type: 'tab.selected', tab: 'lineage' }], state))
  expect(await screen.findByText('Revenue per region and month')).toBeInTheDocument()
  const final = document.querySelector('[data-lineage-id="fct_revenue_by_region"]')
  expect(final).toHaveAttribute('data-status', 'created')
  expect(document.querySelector('[data-lineage-id="src_orders"]')).toHaveAttribute('data-status', 'created')
})

test('tests tab lists results and pills count statuses', () => {
  show(reduce([{ type: 'tab.selected', tab: 'tests' }], atReview()))
  expect(screen.getByText('6 tests passed')).toBeVisible()
  expect(screen.getByText('1 warning')).toBeVisible()
  expect(screen.queryByText(/failed/)).not.toBeInTheDocument()
  expect(screen.getByText('Writes only to scratch until approved')).toBeVisible()
  expect(screen.getByText('2 orphan customer_id values')).toBeVisible()
})

test('data tab shows a captioned table', () => {
  show(reduce([{ type: 'tab.selected', tab: 'data' }], atReview()))
  const table = screen.getByRole('table', { name: 'fct_revenue_by_region' })
  expect(within(table).getAllByRole('row')).toHaveLength(6)
})

test('after deploy the scratch-only pill is gone', () => {
  const state = reduce(deploy('g1', 'e1'), atReview())
  show(state)
  expect(screen.queryByText('Writes only to scratch until approved')).not.toBeInTheDocument()
})
