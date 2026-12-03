/**
 * Demo scenario for the dev mock: "Monthly revenue by region" on the fixture data
 * (backend/scripts/sqlserver_setup.sql: 20 orders, 6 customers, 2 orphan customer_ids).
 * Dev-only: imported solely by mockThreadsApi, which production builds never load.
 */
import type { Artifacts, BuildEvent, Schedule } from '../contract'

export type Step = BuildEvent

let messageSeq = 0
/** An agent message as streamed deltas (a few words per chunk) plus done. */
export function say(text: string): Step[] {
  const id = `m${++messageSeq}`
  const words = text.split(/(?<= )/)
  const chunks: Step[] = []
  for (let i = 0; i < words.length; i += 3) {
    chunks.push({ type: 'message.delta', message_id: id, text: words.slice(i, i + 3).join('') })
  }
  return [...chunks, { type: 'message.done', message_id: id }]
}

const artifact = <K extends keyof Artifacts>(kind: K, data: Artifacts[K]): Step =>
  ({ type: 'artifact.updated', kind, data }) as Step

const SQL: Artifacts['sql'] = {
  models: [
    {
      name: 'stg_orders',
      sql: `SELECT\n  o.id AS order_id,\n  o.customer_id,\n  CAST(o.amount AS DECIMAL(12, 2)) AS amount,\n  o.order_date\nFROM [ETL_STUDIO].[fixture].[orders] AS o\nWHERE o.amount IS NOT NULL`,
    },
    {
      name: 'stg_customers',
      sql: `SELECT\n  c.id AS customer_id,\n  c.name,\n  COALESCE(c.region, 'Unknown') AS region\nFROM [ETL_STUDIO].[fixture].[customers] AS c`,
    },
    {
      name: 'fct_revenue_by_region',
      sql: `SELECT\n  COALESCE(c.region, 'Unknown') AS region,\n  DATEFROMPARTS(YEAR(o.order_date), MONTH(o.order_date), 1) AS month,\n  SUM(o.amount) AS revenue\nFROM [etl].[stg_orders] AS o\nLEFT JOIN [etl].[stg_customers] AS c ON c.customer_id = o.customer_id\nGROUP BY COALESCE(c.region, 'Unknown'), DATEFROMPARTS(YEAR(o.order_date), MONTH(o.order_date), 1)`,
    },
  ],
}

const TESTS: Artifacts['tests'] = {
  results: [
    { name: 'order_id is not null', model: 'stg_orders', status: 'pass', detail: null },
    { name: 'order_id is unique', model: 'stg_orders', status: 'pass', detail: null },
    { name: 'customer_id is not null', model: 'stg_customers', status: 'pass', detail: null },
    { name: 'customer_id is unique', model: 'stg_customers', status: 'pass', detail: null },
    { name: 'region has accepted values', model: 'stg_customers', status: 'pass', detail: null },
    { name: 'row count above zero', model: 'fct_revenue_by_region', status: 'pass', detail: null },
    {
      name: 'every order has a customer',
      model: 'stg_orders',
      status: 'warn',
      detail: '2 orphan customer_id values',
    },
  ],
}

const REVIEW: Artifacts['review'] = {
  findings: [
    { severity: 'info', text: 'SQL matches the spec: one row per region and month, revenue is the sum of order amount.' },
    { severity: 'warn', text: "2 orders have no matching customer; they're reported under region \"Unknown\"." },
  ],
}

type NodeStatus = Artifacts['lineage']['nodes'][number]['status']
export function lineage(created: { staging: boolean; final: boolean }): Step {
  const st = (on: boolean): NodeStatus => (on ? 'created' : 'pending')
  return artifact('lineage', {
    nodes: [
      { id: 'src_orders', label: 'fixture.orders', kind: 'source', status: 'created' },
      { id: 'src_customers', label: 'fixture.customers', kind: 'source', status: 'created' },
      { id: 'stg_orders', label: 'stg_orders', kind: 'staging', status: st(created.staging) },
      { id: 'stg_customers', label: 'stg_customers', kind: 'staging', status: st(created.staging) },
      { id: 'fct_revenue_by_region', label: 'fct_revenue_by_region', kind: 'final', status: st(created.final) },
    ],
    edges: [
      { source: 'src_orders', target: 'stg_orders' },
      { source: 'src_customers', target: 'stg_customers' },
      { source: 'stg_orders', target: 'fct_revenue_by_region' },
      { source: 'stg_customers', target: 'fct_revenue_by_region' },
    ],
  })
}

export function reviewGate(gateId: string): Step {
  return {
    type: 'gate.opened',
    gate_id: gateId,
    gate: 'review',
    title: 'Ready to deploy',
    summary: 'Creates 3 tables in ETL_STUDIO.etl. Nothing has been written yet.',
    objects: ['etl.stg_orders', 'etl.stg_customers', 'etl.fct_revenue_by_region'],
  }
}

/** SQL → tests → review, ending at a fresh review gate (also used after "Request changes"). */
export function buildAndReview(gateId: string): Step[] {
  return [
    { type: 'stage.started', stage: 'sql' },
    artifact('sql', SQL),
    { type: 'stage.completed', stage: 'sql', summary: 'Wrote 3 models; all parse and dry-run cleanly' },
    { type: 'stage.started', stage: 'tests' },
    artifact('tests', TESTS),
    artifact('data', {
      model: 'fct_revenue_by_region',
      columns: ['region', 'month', 'revenue'],
      rows: [
        ['North', '2026-10-01', 4210.5],
        ['South', '2026-10-01', 3180.0],
        ['East', '2026-10-01', 2975.25],
        ['West', '2026-10-01', 3620.75],
        ['Unknown', '2026-10-01', 412.0],
      ],
    }),
    { type: 'stage.completed', stage: 'tests', summary: '6 of 7 tests pass; 1 warning' },
    { type: 'stage.started', stage: 'review' },
    artifact('review', REVIEW),
    ...say('Built 2 staging tables and 1 final table. 6 of 7 tests pass; the one warning is those 2 orders.'),
    reviewGate(gateId),
  ]
}

export function firstRequest(gateId: string): Step[] {
  return [
    { type: 'stage.started', stage: 'requirements' },
    ...say('Building monthly revenue by region from the sales orders and customers, refreshed hourly.'),
    artifact('spec', {
      goal: 'Monthly revenue by region',
      outputs: ['fct_revenue_by_region'],
      grain: 'One row per region and month',
      keys: ['region', 'month'],
      freshness: 'Hourly',
      assumptions: ['Revenue is the sum of order amount.', 'Orders without a matching customer count under region "Unknown".'],
    }),
    { type: 'stage.completed', stage: 'requirements', summary: 'Goal, grain and freshness agreed' },
    { type: 'stage.started', stage: 'sources' },
    artifact('sources', {
      tables: [
        { database: 'ETL_STUDIO', schema: 'fixture', name: 'orders', rows: 20 },
        { database: 'ETL_STUDIO', schema: 'fixture', name: 'customers', rows: 6 },
      ],
    }),
    { type: 'stage.completed', stage: 'sources', summary: 'Found orders and customers in ETL_STUDIO.fixture' },
    { type: 'stage.started', stage: 'profile' },
    artifact('profile', {
      tables: [
        {
          name: 'fixture.orders',
          rows: 20,
          columns: [
            { name: 'id', null_pct: 0, distinct: 20 },
            { name: 'customer_id', null_pct: 0, distinct: 8 },
            { name: 'amount', null_pct: 0, distinct: 19 },
            { name: 'order_date', null_pct: 0, distinct: 15 },
          ],
        },
        {
          name: 'fixture.customers',
          rows: 6,
          columns: [
            { name: 'id', null_pct: 0, distinct: 6 },
            { name: 'name', null_pct: 0, distinct: 6 },
            { name: 'region', null_pct: 0, distinct: 4 },
          ],
        },
      ],
      risks: ["2 orders point to customers that don't exist."],
    }),
    { type: 'stage.completed', stage: 'profile', summary: '2 tables profiled; 1 risk' },
    ...say('2 orders point to customers that don\'t exist. I\'ll keep them under region "Unknown" rather than dropping revenue.'),
    { type: 'stage.started', stage: 'design' },
    artifact('design', {
      models: [
        { name: 'stg_orders', layer: 'staging', description: 'Typed orders with a non-null amount' },
        { name: 'stg_customers', layer: 'staging', description: 'One row per customer with region' },
        { name: 'fct_revenue_by_region', layer: 'final', description: 'Revenue per region and month' },
      ],
    }),
    lineage({ staging: false, final: false }),
    { type: 'stage.completed', stage: 'design', summary: '2 staging models and 1 final model' },
    ...buildAndReview(gateId),
  ]
}

export function deploy(gateId: string, enableGateId: string): Step[] {
  return [
    { type: 'gate.resolved', gate_id: gateId, decision: 'approve' },
    { type: 'stage.started', stage: 'deploy' },
    lineage({ staging: true, final: false }),
    lineage({ staging: true, final: true }),
    { type: 'stage.completed', stage: 'deploy', summary: 'Created 3 tables in ETL_STUDIO.etl' },
    { type: 'stage.started', stage: 'schedule' },
    {
      type: 'gate.opened',
      gate_id: enableGateId,
      gate: 'enable',
      title: 'Turn on the schedule',
      summary: 'Choose how often the pipeline refreshes. It stays off until you turn it on.',
      objects: [],
    },
  ]
}

const SCHEDULE_TEXT: Record<Schedule, string> = {
  hourly: 'Deployed. Next refresh in one hour.',
  daily: 'Deployed. Next refresh tomorrow at 06:00.',
  manual: 'Deployed. Runs only when you start it.',
}

export function enable(gateId: string, schedule: Schedule): Step[] {
  return [
    { type: 'gate.resolved', gate_id: gateId, decision: 'approve' },
    { type: 'stage.completed', stage: 'schedule', summary: `Schedule on: ${schedule}` },
    ...say(SCHEDULE_TEXT[schedule]),
  ]
}

export function changes(gateId: string, comment: string, nextGateId: string): Step[] {
  return [
    { type: 'gate.resolved', gate_id: gateId, decision: 'changes' },
    ...say(`Updated the design based on your comment: “${comment}”.`),
    ...buildAndReview(nextGateId),
  ]
}
