import { screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { beforeEach, expect, test } from 'vitest'
import { json, stubFetch } from '../test/fetch'
import { renderAt } from '../test/render'

beforeEach(() => {
  stubFetch({
    'GET /api/connections': () => json([]),
    'GET /api/llm/providers': () => json([]),
  })
})

test('root redirects to build', () => {
  renderAt('/')
  expect(screen.getByRole('link', { name: 'Build' })).toHaveAttribute('aria-current', 'page')
})

test('rail has the five destinations with tooltips', () => {
  renderAt('/build')
  const names = ['Build', 'Pipelines', 'Runs', 'Data sources', 'Settings']
  for (const name of names) {
    expect(screen.getByRole('link', { name })).toHaveAttribute('title', name)
  }
  expect(screen.getByRole('img', { name: 'MathCo' })).toHaveAttribute('src', '/brand/rgb_peach_symbol.svg')
})

test('rail navigates by keyboard', async () => {
  const user = userEvent.setup()
  renderAt('/build')
  const target = screen.getByRole('link', { name: 'Data sources' })
  while (document.activeElement !== target) await user.tab()
  await user.keyboard('{Enter}')
  expect(screen.getByRole('heading', { name: 'Data sources' })).toBeVisible()
  expect(target).toHaveAttribute('aria-current', 'page')
})

test.each([
  ['/pipelines', 'Pipelines arrive with scheduling and monitoring.'],
  ['/runs', 'Runs arrive with scheduling and monitoring.'],
  ['/settings', 'Settings arrive with alerts and defaults.'],
])('unbuilt screen %s says when it arrives', (path, text) => {
  renderAt(path)
  expect(screen.getByText(text)).toBeVisible()
})

test('unknown paths go to build', () => {
  renderAt('/nope')
  expect(screen.getByRole('link', { name: 'Build' })).toHaveAttribute('aria-current', 'page')
})
