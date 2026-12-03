# F1 Frontend Foundations Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A Daylight-styled React app with a working Data sources screen and LLM provider picker on the real API, plus the Build workspace (conversation, stepper, gate cards, artifact tabs) driven by a dev-only mock of the spec's thread/SSE API.

**Architecture:** `frontend/` is a Vite + React + TS (strict) app. It talks to FastAPI through a Vite dev proxy (`/api` → `http://127.0.0.1:8000`). Server state uses TanStack Query. The Build screen is a pure reducer (`buildReducer`) fed by SSE events from a `ThreadsApi` transport, which is either the real HTTP/SSE client or a scripted mock selected by `VITE_MOCK_BUILD=1`. This plan pins the event and artifact payload shapes; backend Phase 2 must emit exactly these.

**Tech Stack:** Node 24, npm, Vite, React 19, TypeScript (strict), React Router, TanStack Query, `@microsoft/fetch-event-source`, Radix UI (`radix-ui`), Tailwind CSS v4 (`@tailwindcss/vite`), `@xyflow/react`, `@monaco-editor/react` + `monaco-editor` (local, no CDN), Vitest + Testing Library + jsdom, Playwright (chromium).

**Spec:** `docs/superpowers/specs/2026-12-02-etl-studio-revamp-design.md`, chiefly §6.8 (API and SSE event names), §7 (frontend) and §10 (Graphik licence open item).

**Deliberately not used yet (spec §7.1 names them):**
- **Zustand:** build state is one `useReducer`, and there is no cross-screen UI state yet.
- **Motion:** F1's only motion (the breathing step and 180 ms transitions) is CSS.

Add each when a screen needs it; Motion arrives with the deploy cascade in Phase 3.

**Owner decisions for this plan:**
- **Scope:** shell, real screens, and a mocked Build workspace. This plan runs ahead of backend Phase 2.
- **Execution:** inline.

## Global Constraints

- **Location and tooling:**
  - The app lives in `frontend/`.
  - Commands run from the repo root as `npm --prefix frontend run <script>`.
  - `package-lock.json` is committed, and dependencies are installed with exact versions (`.npmrc`: `save-exact=true`).
- **TypeScript:** `strict: true`, plus `noUncheckedIndexedAccess`. No `any`, which ESLint enforces with `@typescript-eslint/no-explicit-any`.
- **Theme:**
  - Tailwind theme values are the brand tokens only (spec §7.1). `@theme` resets `--color-*` and defines exactly these colours:
    - purple `#220047`, peach `#FFA497`
    - light-mint `#B3EEE1`, mint `#2ECDAA`
    - light-pink `#FFC5CF`, pink `#FB5B66`
    - light-blue `#C9DEF4`, blue `#478BDB`
    - light-brown `#EBE3D6`, light-grey `#E4EAEA`, grey `#7C8795`
    - white `#FFFFFF`
  - Ink is `#220047`, never pure black.
- **Surfaces:**
  - Rail: purple, with the peach MathCo symbol.
  - Conversation: white.
  - Workspace backdrop: the `New_Gradient-02.jpg` grain gradient, with artifacts on white.
  - User message bubble: light-blue.
- **Peach means "your turn" and nothing else:** gate cards, the current step, the active tab underline.
- **Status colours:** pass/created light-mint (mint dots/lines); fail light-pink (pink); running light-blue (blue); warning light-brown. All with purple text.
- **Type:**
  - Graphik Compact for headings, buttons, labels and step names.
  - Graphik for body text.
  - Monospace for SQL only.
  - Sentence case throughout. No right-aligned text.
- **Framing:** peach neuron-grid corner marks frame the active artifact.
- **Motion:**
  - Only the current step breathes, and only while an agent is working. It stops when input is needed.
  - Other transitions answer user actions: 180 ms.
  - `prefers-reduced-motion: reduce` disables all motion.
- **Accessibility:** visible keyboard focus, full keyboard operation of gates, WCAG AA.
- **Error copy:** one plain sentence saying what happened and how to fix it. No stack traces, and never echo a submitted DSN.
- **Brand assets:**
  - The Graphik fonts, the gradient and the logo SVGs are **not committed**: the Graphik web licence is an open item (spec §10).
  - They live in git-ignored `frontend/public/brand/`.
  - The app must render correctly without them: `system-ui` fonts, a CSS gradient fallback, and the logo `alt` text.
- **No runtime CDN calls.** Monaco loads from the local `monaco-editor` package.
- **The mock is dev-only:** it runs only when `VITE_MOCK_BUILD=1`. A production build without that variable must not include the mock module (verified in Task 9).
- **Backend API (exists today):**
  - `GET /health`, `GET /llm/providers`
  - `GET/POST /connections`, `PATCH /connections/{id}`, `POST /connections/{id}/test`
  - Errors are `{"detail": str}` (404, 409) or `{"detail": [{"loc","msg","type"}]}` (422).

## Review Focus

1. **Backend not running.** Every real-API screen shows "Can't reach the ETL Studio service. Start the backend and try again." instead of a blank or crashed screen. → Task 3 `apiFetch maps network failure to a plain sentence`, Task 4 `shows service-down message`.
2. **Stream drops mid-build.** An `error` event, or a stream that ends without `message.done`/`gate.opened`, leaves no breathing step and re-enables the input, with a plain error line. → Task 5 `stream end without done stops working`, Task 7 `input re-enabled after stream error`.
3. **Double-clicking a gate decision.** Exactly one decision request is sent, and the buttons stay disabled while it is pending and after the gate is resolved. → Task 7 `approve sends one decision on double click`.
4. **Hostile or long names.** A connection named `<img src=x onerror=alert(1)>` or 300 characters long renders as literal text and is truncated with a `title`, without breaking the layout. → Task 4 `renders hostile names as text`.
5. **Can't start a build.** With no data source, or (outside mock mode) an unconfigured provider, the Start control is disabled with a sentence saying what to do, and the missing env vars are listed by name. → Task 7 `start disabled without connection`, `unconfigured provider lists missing vars`.

---

### Task 1: Scaffold, brand theme and test harness

**Files:**
- Create: `frontend/` (Vite React-TS template), `frontend/.npmrc`, `frontend/src/styles/theme.css`, `frontend/src/test/setup.ts`, `frontend/src/test/brand-guard.test.ts`, `frontend/README.md`
- Modify: `.gitignore` (add `frontend/node_modules/`, `frontend/dist/`, `frontend/public/brand/`, `frontend/test-results/`, `frontend/playwright-report/`), `CLAUDE.md` (frontend commands)

**Interfaces:**
- Produces:
  - npm scripts:
    - `dev` (vite), `dev:mock` (`VITE_MOCK_BUILD=1` via `vite --mode mock`, with `.env.mock` = `VITE_MOCK_BUILD=1`)
    - `build`, `typecheck` (`tsc -b`), `lint` (eslint), `test` (`vitest run`)
    - `e2e` (Playwright, Task 9)
  - Vite proxy `/api` → `http://127.0.0.1:8000`, with `/api` stripped.
  - Tailwind utilities `bg-purple`, `text-purple`, `bg-peach`, `bg-light-mint`, … `font-display` (Graphik Compact), `font-sans` (Graphik), `font-mono`.
  - CSS custom property `--ease-ui: 180ms`.
- Brand assets: copy these into `frontend/public/brand/` from `.superpowers/brainstorm/877-1796198498/content/`. The README lists them and says where to get them.
  - `Graphik-{Light,Regular,Medium}.otf`
  - `GraphikCompact-{Light,Regular,Medium}.otf`
  - `New_Gradient-02.jpg`
  - `rgb_peach_symbol.svg`

- [ ] **Step 1:** Scaffold with `npm create vite@latest frontend -- --template react-ts`. Add `.npmrc` `save-exact=true`, then install the stack listed in the header plus `@tailwindcss/vite tailwindcss vitest jsdom @testing-library/react @testing-library/user-event @testing-library/jest-dom`.
- [ ] **Step 2: Write the failing brand-guard test** (`src/test/brand-guard.test.ts`, reads files with `node:fs` + `import.meta.glob`-free recursion):

```ts
test('no colour literals outside theme.css', () => {
  // every *.ts, *.tsx, *.css under src except styles/theme.css
  expect(filesWithHexColours).toEqual([])          // /#[0-9a-fA-F]{3,8}\b/
})
test('no pure black or Tailwind default palette', () => {
  expect(filesMatching(/\b(text|bg|border)-(black|gray|slate|zinc|neutral|stone)\b/)).toEqual([])
})
test('theme defines exactly the brand colours', () => {
  expect(themeColourTokens()).toEqual({ purple:'#220047', peach:'#FFA497', 'light-mint':'#B3EEE1', mint:'#2ECDAA',
    'light-pink':'#FFC5CF', pink:'#FB5B66', 'light-blue':'#C9DEF4', blue:'#478BDB', 'light-brown':'#EBE3D6',
    'light-grey':'#E4EAEA', grey:'#7C8795', white:'#FFFFFF' })
})
```

- [ ] **Step 3:** Run `npm --prefix frontend run test`. Expected: FAIL, because `theme.css` is missing and the template CSS has hex colours.
- [ ] **Step 4: Write `theme.css`.**
  - `@import "tailwindcss";`
  - `@theme { --color-*: initial; …tokens…; --font-sans: "Graphik", system-ui, sans-serif; --font-display: "Graphik Compact", "Graphik", system-ui, sans-serif; --font-mono: "Cascadia Code", Consolas, monospace; }`
  - `@font-face` rules pointing at `/brand/*.otf` with `font-display: swap`.
  - `body { color: var(--color-purple) }`
  - A global `:focus-visible` outline (2 px purple, offset 2 px).
  - `@media (prefers-reduced-motion: reduce) { *, *::before, *::after { animation: none !important; transition: none !important } }`
  - Delete the template's `App.css`/`index.css` colours.
- [ ] **Step 5:** Rerun. Expected: PASS. Then run `npm --prefix frontend run typecheck` and `lint`, both clean.
- [ ] **Step 6: Commit** `build(frontend): scaffold Vite React app with Daylight brand theme`.

---

### Task 2: App shell, rail and routes

**Files:**
- Create: `frontend/src/app/App.tsx`, `app/Rail.tsx`, `app/routes.tsx`, `app/EmptyScreen.tsx`
- Test: `frontend/src/app/App.test.tsx`

**Interfaces:**
- Produces:
  - Routes: `/` → redirect to `/build`; `/build`; `/sources`; `/pipelines`; `/runs`; `/settings`.
  - `<EmptyScreen title body />` for the screens not built yet. Copy:
    - Pipelines: "Pipelines arrive with scheduling and monitoring."
    - Runs: "Runs arrive with scheduling and monitoring."
    - Settings: "Settings arrive with alerts and defaults."
  - The rail has five links, each with `aria-label` and a tooltip `title`: Build `＋`, Pipelines `≋`, Runs `◷`, Data sources `⛁`, Settings `⚙`. Active: `aria-current="page"`, with a peach glyph on a peach-tinted square.
  - The rail top shows `<img src="/brand/rgb_peach_symbol.svg" alt="MathCo">`.

- [ ] **Step 1: Write failing tests:**

```tsx
test('root redirects to build', () => { renderAt('/'); expect(screen.getByRole('link',{name:'Build'})).toHaveAttribute('aria-current','page') })
test('rail navigates by keyboard', async () => { renderAt('/build'); await user.tab()…; await user.keyboard('{Enter}') /* on Data sources */; expect(screen.getByRole('heading',{name:'Data sources'})).toBeVisible() })
test('unbuilt screens say when they arrive', () => { renderAt('/runs'); expect(screen.getByText('Runs arrive with scheduling and monitoring.')).toBeVisible() })
```

- [ ] **Step 2:** Run `npm --prefix frontend run test -- src/app`. Expected: FAIL.
- [ ] **Step 3:** Implement. Layout: CSS grid `56px 1fr`, with `<Rail>` and `<main>`. `App` wraps `QueryClientProvider` (`retry: 1`, `refetchOnWindowFocus: false`) and `BrowserRouter`. The Data sources route renders a heading for now (Task 4 fills it in).
- [ ] **Step 4:** Rerun. Expected: PASS.
- [ ] **Step 5: Commit** `feat(frontend): app shell with rail and routes`.

---

### Task 3: API client, connections and providers hooks

**Files:**
- Create: `frontend/src/api/http.ts`, `api/connections.ts`, `api/providers.ts`
- Test: `frontend/src/api/http.test.ts`, `api/hooks.test.tsx`

**Interfaces:**
- Produces:
  - `class ApiError extends Error { status: number }`. Its `message` is always one plain sentence:
    - status 0: `SERVICE_DOWN = "Can't reach the ETL Studio service. Start the backend and try again."`
    - `{detail: string}`: that string.
    - A 422 list: the first item's `msg`, minus pydantic's `"Value error, "` prefix.
    - Anything else: "Something went wrong (HTTP <status>). Try again."
  - `apiFetch<T>(path: string, init?: RequestInit & { json?: unknown }) -> Promise<T>`: base `/api`, JSON headers, and 204 → `undefined`.
  - `apiFieldErrors(err: ApiError) -> Record<string, string>`: maps a 422's last `loc` element to its `msg`. Task 4's form uses it.
  - Types:
    - `SqlServerConfig { dsn_env; target_database; target_schema; scratch_schema; source_databases: string[]; file_folder: string | null }`
    - `Connection { id; name; kind: 'sqlserver'; config: SqlServerConfig; send_sample_rows: boolean; created_by; created_at }`
    - `ConnectionInput { name; kind: 'sqlserver'; config: Omit<SqlServerConfig,'file_folder'> & { file_folder?: string | null }; send_sample_rows?: boolean }`
    - `ConnectionCheck { ok: boolean; message: string; server_version: string | null }`
    - `ProviderInfo { name: 'azure_openai' | 'groq'; label; configured: boolean; missing: string[] }`
  - Hooks:
    - `useConnections()`, `useCreateConnection()`, `useUpdateConnection()` (`{id, patch: Partial<ConnectionInput>}`): mutations invalidate `['connections']`.
    - `useTestConnection()`: mutation, returns `ConnectionCheck`.
    - `useProviders()`.

- [ ] **Step 1: Write failing tests** (stub `globalThis.fetch` with `vi.fn`):

```ts
test('apiFetch maps network failure to a plain sentence', async () => { fetchRejects(new TypeError('Failed to fetch')); await expect(apiFetch('/health')).rejects.toMatchObject({ status: 0, message: SERVICE_DOWN }) })
test('409 detail becomes the message', …)       // {"detail":"A connection with this name already exists."}
test('422 first msg without Value error prefix', …) // msg "Value error, The scratch schema must be different from the target schema."
test('apiFieldErrors keys by last loc', …)       // loc ["body","config","dsn_env"] → {dsn_env: msg}
test('useCreateConnection invalidates the list', …)
```

- [ ] **Step 2:** Run `npm --prefix frontend run test -- src/api`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Rerun. Expected: PASS.
- [ ] **Step 5: Commit** `feat(frontend): API client with plain-sentence errors, connections and providers hooks`.

---

### Task 4: Data sources screen

**Files:**
- Create: `frontend/src/sources/SourcesScreen.tsx`, `sources/ConnectionForm.tsx`, `sources/ConnectionRow.tsx`
- Test: `frontend/src/sources/SourcesScreen.test.tsx`

**Interfaces:**
- Consumes: Task 3 hooks and `apiFieldErrors`.
- Behaviour:
  - Heading "Data sources", plus the button "Add data source".
  - The list shows name, kind ("SQL Server"), target `database.schema`, scratch schema and sources. Long names truncate with `title`.
  - Per row:
    - A **Send sample rows to the model** switch (Radix Switch → PATCH `send_sample_rows`, optimistic, reverts on error).
    - **Test connection** → an inline result pill: mint "Connected · <server_version first line>", or pink with the message.
    - **Edit** → dialog.
  - Empty list: "No data sources yet. Add one to start building pipelines."
  - The add/edit form is a Radix Dialog with these fields:
    - Name
    - "Connection string variable" (hint: "The name of the environment variable that holds the connection string, for example ETL_SQLSERVER_DSN. Never paste the connection string itself.")
    - Target database
    - Target schema (default `etl`)
    - Scratch schema (default `scratch`)
    - Source databases (comma-separated)
    - File folder (optional)
  - Client-side, before sending:
    - `dsn_env` must match `^[A-Z_][A-Z0-9_]*$`, else "Enter the name of an environment variable, not the connection string itself."
    - Required fields must be non-blank.
  - Server 409/422 errors show on the field (`apiFieldErrors`) or at the form top.
  - Dialog submit button: "Save data source". It is disabled while pending.
  - The service-down state renders `SERVICE_DOWN` with a "Try again" button (refetch).

- [ ] **Step 1: Write failing tests** (mock `fetch` per route):

```tsx
test('lists connections and empty state', …)
test('shows service-down message', …)                       // fetch rejects → SERVICE_DOWN text + Try again refetches
test('add form blocks a pasted connection string', …)       // dsn_env "Server=x;PWD=y" → hint shown, no POST sent, value not echoed elsewhere
test('server 409 shows on the form', …)
test('sample-rows switch patches and reverts on error', …)
test('test connection shows result pill', …)               // ok → "Connected"; fail → message text
test('renders hostile names as text', …)                    // name '<img src=x onerror=alert(1)>' → getByText(literal); container has no <img> besides none expected
```

- [ ] **Step 2:** Run `npm --prefix frontend run test -- src/sources`. Expected: FAIL.
- [ ] **Step 3:** Implement and wire the `/sources` route.
- [ ] **Step 4:** Rerun. Expected: PASS.
- [ ] **Step 5: Commit** `feat(frontend): data sources screen on the connections API`.

---

### Task 5: Build contract and reducer

**Files:**
- Create: `frontend/src/build/contract.ts`, `build/reducer.ts`
- Test: `frontend/src/build/reducer.test.ts`

**Interfaces — the SSE contract (backend Phase 2 must emit exactly this):**

```ts
export const STAGES = ['requirements','sources','profile','design','sql','tests','review','deploy','schedule'] as const
export type Stage = typeof STAGES[number]
export const STAGE_LABEL: Record<Stage,string> = { requirements:'Requirements', sources:'Sources', profile:'Profile',
  design:'Design', sql:'SQL', tests:'Tests', review:'Review', deploy:'Deploy', schedule:'Schedule' }
export type ArtifactKind = 'spec'|'sources'|'profile'|'design'|'sql'|'tests'|'review'|'lineage'|'data'
export interface Artifacts {
  spec: { goal: string; outputs: string[]; grain: string; keys: string[]; freshness: string; assumptions: string[] }
  sources: { tables: { database: string; schema: string; name: string; rows: number | null }[] }
  profile: { tables: { name: string; rows: number; columns: { name: string; null_pct: number; distinct: number }[] }[]; risks: string[] }
  design: { models: { name: string; layer: 'staging'|'intermediate'|'final'; description: string }[] }
  sql: { models: { name: string; sql: string }[] }
  tests: { results: { name: string; model: string; status: 'pass'|'fail'|'warn'; detail: string | null }[] }
  review: { findings: { severity: 'info'|'warn'|'error'; text: string }[] }
  lineage: { nodes: { id: string; label: string; kind: 'file'|'source'|'staging'|'intermediate'|'final'; status: 'pending'|'created' }[]; edges: { source: string; target: string }[] }
  data: { model: string; columns: string[]; rows: (string|number|null)[][] }
}
export type GateKind = 'review'|'enable'
export type BuildEvent =
  | { type:'message.delta'; message_id: string; text: string }
  | { type:'message.done'; message_id: string }
  | { type:'stage.started'; stage: Stage }
  | { type:'stage.completed'; stage: Stage; summary: string }
  | { type:'stage.failed'; stage: Stage; error: string }
  | { [K in ArtifactKind]: { type:'artifact.updated'; kind: K; data: Artifacts[K] } }[ArtifactKind]
  | { type:'gate.opened'; gate_id: string; gate: GateKind; title: string; summary: string; objects: string[] }
  | { type:'gate.resolved'; gate_id: string; decision: GateDecision['decision'] }
  | { type:'error'; message: string }
export type GateDecision =
  | { decision:'approve'; schedule?: 'hourly'|'daily'|'manual' }
  | { decision:'changes'; comment: string }
export type GateOpened = Extract<BuildEvent, { type: 'gate.opened' }>
// On the wire: SSE `event:` = type, `data:` = the JSON object without `type`.
```

- **Reducer state:** `BuildState { status: 'idle'|'working'|'waiting'|'error'; timeline: TimelineItem[]; stages: Record<Stage,'todo'|'current'|'done'|'failed'>; artifacts: Partial<Artifacts>; openGate: GateOpened | null; activeTab: Tab; error: string | null }`.
  - `TimelineItem` is one of `{kind:'user', text}`, `{kind:'agent', id, text, done}`, `{kind:'stage', stage, text}`, `{kind:'gate', gate_id, …, resolved: decision | null}`.
- **Tabs:** `Tab = 'spec'|'sources'|'profile'|'lineage'|'sql'|'tests'|'data'`.
- **Stage → tab:** requirements→spec, sources→sources, profile→profile, design→lineage, sql→sql, tests→tests, review→sql, deploy→lineage, schedule→lineage.
- **Actions:** `BuildEvent | {type:'user.sent', text} | {type:'gate.deciding'} | {type:'stream.closed'} | {type:'tab.selected', tab}`.

- [ ] **Step 1: Write failing tests:**

```ts
test('deltas stream into one agent message', …)
test('stage.started marks current, earlier stages done, and follows the tab', …)
test('user tab choice sticks until the next stage starts', …)
test('gate.opened sets waiting and stops working', …)          // status 'waiting', openGate set
test('gate.resolved records decision on the timeline item', …)
test('stream end without done stops working', …)              // {type:'stream.closed'} while 'working' → status 'error', error "The connection to the build was lost. Send your message again to continue."
test('error event shows message and stops working', …)
test('artifact.updated stores data by kind', …)
```

- [ ] **Step 2:** Run `npm --prefix frontend run test -- src/build/reducer`. Expected: FAIL.
- [ ] **Step 3:** Implement `buildReducer(state: BuildState, action: BuildAction): BuildState` and `initialBuildState`.
- [ ] **Step 4:** Rerun. Expected: PASS.
- [ ] **Step 5: Commit** `feat(frontend): build SSE contract and reducer`.

---

### Task 6: Thread transports — HTTP/SSE and dev mock

**Files:**
- Create: `frontend/src/build/threadsApi.ts`, `build/httpThreadsApi.ts`, `build/mock/mockThreadsApi.ts`, `build/mock/scenario.ts`
- Test: `frontend/src/build/httpThreadsApi.test.ts`, `build/mock/mockThreadsApi.test.ts`

**Interfaces:**
- `interface ThreadsApi`:
  - `createThread(input: {provider: ProviderInfo['name']; connection_id: string}) -> Promise<{id: string}>`
  - `sendMessage(threadId: string, text: string, onEvent: (e: BuildEvent) => void, signal: AbortSignal) -> Promise<void>`
  - `resolveGate(threadId: string, gateId: string, decision: GateDecision, onEvent: (e: BuildEvent) => void, signal: AbortSignal) -> Promise<void>`
- `threadsApi: ThreadsApi` in `threadsApi.ts`:
  - `import.meta.env.VITE_MOCK_BUILD === '1' ? (await import('./mock/mockThreadsApi')).mockThreadsApi : httpThreadsApi`.
  - The dynamic import keeps the mock out of production bundles.
  - Exported as `getThreadsApi(): Promise<ThreadsApi>`.
  - Also `export const MOCK_MODE: boolean`.
- **`httpThreadsApi`:**
  - `POST /api/threads`.
  - `POST /api/threads/{id}/messages` `{text}` and `POST /api/threads/{id}/gates/{gate_id}` with the decision, both read as SSE via `fetchEventSource`.
  - Maps `msg.event` + `JSON.parse(msg.data)` → `BuildEvent`.
  - On an HTTP error status it rejects with `ApiError`.
  - `onerror` rethrows (no auto-retry).
- **`mockThreadsApi(delayMs = 350)`**, the factory used by tests with `delayMs = 0`, plays `scenario.ts`. The scenario uses the mockup copy, "Monthly revenue by region":
  - **First message:** stages requirements → sources → profile → design → sql → tests → review. Along the way:
    - Stage summaries, and agent messages streamed as deltas.
    - Artifacts:
      - spec
      - sources (`SalesDemo.dbo.orders` 20 rows, `SalesDemo.dbo.customers` 6 rows)
      - profile, with the risk "12 orders point to customers that don't exist."
      - design: `stg_orders`, `stg_customers`, `fct_revenue_by_region`
      - sql, for those three models
      - tests: 6 pass, 1 warn "12 orphan customer_id values"
      - review findings
      - lineage, with all nodes `pending`
      - data: 5 rows of region and revenue
    - Then `gate.opened` review: title "Ready to deploy"; summary "Creates 3 tables in ETL_STUDIO.etl. Nothing has been written yet."; objects are the 3 names.
  - **Review gate `approve`:** `gate.resolved`, then stage deploy. Lineage nodes switch to `created` one at a time, source → staging → final. Then `gate.opened` enable: title "Turn on the schedule"; summary "Choose how often the pipeline refreshes."
  - **Review gate `changes`:** `gate.resolved`, an agent reply "Updated the design based on your comment.", then the sql/tests/review stages again and a new review gate.
  - **Enable gate `approve`:** stage schedule completes, then "Deployed. Next refresh in one hour." (hourly), "…tomorrow at 06:00." (daily) or "Runs only when you start it." (manual).
  - **A message while a gate is open:** one agent reply "The review is waiting for your decision. Use the buttons on the card." The gate stays open.

- [ ] **Step 1: Write failing tests:**

```ts
test('http transport parses SSE events', …)            // fetch stub returns a ReadableStream body: "event: stage.started\ndata: {\"stage\":\"sources\"}\n\n" → onEvent({type:'stage.started',stage:'sources'})
test('http transport rejects with ApiError on 404', …)
test('mock first message ends at the review gate', …)  // collect events; last is gate.opened review; artifacts for every ArtifactKind emitted
test('mock approve then enable completes', …)
test('mock message during open gate does not resolve it', …)
test('mock changes loops back to a new review gate', …)
```

- [ ] **Step 2:** Run `npm --prefix frontend run test -- src/build`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Rerun. Expected: PASS.
- [ ] **Step 5: Commit** `feat(frontend): thread transports for real SSE and the dev mock`.

---

### Task 7: Build conversation

**Files:**
- Create: `frontend/src/build/BuildScreen.tsx`, `build/useBuild.ts`, `build/ConversationHeader.tsx`, `build/Timeline.tsx`, `build/GateCard.tsx`, `build/Composer.tsx`
- Test: `frontend/src/build/BuildScreen.test.tsx`

**Interfaces:**
- Consumes: `buildReducer` (Task 5), `getThreadsApi` / `MOCK_MODE` (Task 6), `useConnections` / `useProviders` (Task 3).
- Produces: `useBuild() -> { state, start(text, provider, connectionId), send(text), decide(decision), selectTab(tab) }`. It aborts in-flight streams on unmount and dispatches `stream.closed` after each stream ends.
- **Layout:** grid `minmax(0,0.95fr) minmax(0,1.25fr)`, with the conversation (white) and the workspace (Task 8). Below 1024 px wide it becomes one column, conversation first.
- **Header:**
  - Title "New pipeline", then the spec goal once known.
  - Pickers: provider (Radix Select) and target connection (Radix Select), both locked after start (rendered as text "Groq · local").
  - Real mode: unconfigured providers are disabled, with "Set ETL_GROQ_API_KEY, ETL_GROQ_MODEL." under the picker.
  - Mock mode: a light-brown banner "Demo mode: the build conversation is simulated. No model or database is called." Any provider can be chosen.
- **Start conditions:** the composer is disabled with a sentence until both a provider and a connection are chosen.
  - No connections: "Add a data source first.", with a link to `/sources`.
  - No configured provider (real mode): "Configure an LLM provider in the backend .env, then reload."
- **Timeline:**
  - User bubbles are light-blue and right-aligned *as bubbles*; the text inside stays left-aligned.
  - Agent messages have a light-grey border, and text streams in.
  - Stage lines are compact ("Profile · 2 tables profiled", with a mint dot or a pink dot plus error).
  - Gate cards are peach.
- **GateCard:**
  - Review gate:
    - Title, summary, and objects as a list.
    - Review findings come from `artifacts.review`, each with a severity pill.
    - Buttons: **Approve and deploy** (primary purple) and **Request changes** (ghost), which reveals a textarea ("What should change?", required) and **Send changes**.
  - Enable gate: a radio group for hourly, daily, or manual only, plus **Turn on schedule**.
  - Once resolved, the card collapses to "Approved." / "Changes requested." / "Schedule on: hourly.".
  - Buttons are disabled from the first click until `gate.resolved`.
  - All controls are reachable by Tab and work with Enter/Space.
- **Composer:** textarea with placeholder "Describe the pipeline you need" (before start) / "Ask about this pipeline" (after start), and a send button. Enter sends; Shift+Enter adds a newline. It is disabled while `status==='working'`.

- [ ] **Step 1: Write failing tests** (inject `mockThreadsApi(0)` through a test-only provider, `ThreadsApiProvider`, rather than the env flag; stub the providers/connections fetches):

```tsx
test('start disabled without connection', …)             // empty connections → "Add a data source first." + link to /sources
test('unconfigured provider lists missing vars', …)        // real mode: groq missing → "Set ETL_GROQ_API_KEY, ETL_GROQ_MODEL."
test('first message streams to the review gate', …)       // gate card "Ready to deploy" visible; composer enabled
test('approve sends one decision on double click', …)     // spy on resolveGate; dblclick → called once; buttons disabled
test('gate is fully keyboard operable', …)                // Tab to Approve, Enter → enable gate; select Daily with arrows, Enter
test('request changes requires a comment', …)
test('message during open gate keeps the gate open', …)
test('input re-enabled after stream error', …)            // transport emits {type:'error'} → message shown, composer enabled
```

- [ ] **Step 2:** Run `npm --prefix frontend run test -- src/build/BuildScreen`. Expected: FAIL.
- [ ] **Step 3:** Implement. `ThreadsApiProvider` defaults to `getThreadsApi()` and lets tests pass an instance.
- [ ] **Step 4:** Rerun. Expected: PASS.
- [ ] **Step 5: Commit** `feat(frontend): build conversation with gates and provider/target pickers`.

---

### Task 8: Workspace — stepper and artifact tabs

**Files:**
- Create: `frontend/src/build/workspace/Workspace.tsx`, `workspace/Stepper.tsx`, `workspace/tabs/{SpecView,SourcesView,ProfileView,LineageView,SqlView,TestsView,DataView}.tsx`, `workspace/layoutLineage.ts`, `workspace/monaco.ts`
- Test: `frontend/src/build/workspace/Workspace.test.tsx`, `workspace/layoutLineage.test.ts`

**Interfaces:**
- Consumes: `BuildState`, `selectTab`.
- **Backdrop:** `url(/brand/New_Gradient-02.jpg)`, falling back to a `linear-gradient(135deg, light-brown, light-blue)`. The artifact sits on a white card with peach corner marks (`::before`/`::after`, 10 px, 1.5 px).
- **`<Stepper stages status>`:**
  - Nine steps with `STAGE_LABEL`, in Graphik Compact.
  - A done step has a mint dot and a mint bar. The current step has a peach dot and `aria-current="step"`; it gets the `breathing` class **only when `status==='working'`**. A todo step has a grey ring. A failed step has a pink dot.
  - It's an ordered list (`<ol>`).
- **Tabs:** Radix Tabs with seven tabs, Spec · Sources · Profile · Lineage · SQL · Tests · Data. The active underline is peach.
  - A tab without its artifact shows "Nothing here yet. This fills in when the <Stage> step runs."
  - Views:
    - Spec: definition list.
    - Sources: table.
    - Profile: per-table column table, plus a risks list with light-brown pills.
    - Lineage: React Flow, read-only. Nodes are white; `created` nodes are light-mint with a mint border; file nodes are dashed. Under the graph, the design model list.
    - SQL: a model list on the left and a read-only Monaco on the right (`language: 'sql'`, theme from tokens via `defineTheme`), lazy-loaded with `<pre>` as the fallback.
    - Tests: list with status pills.
    - Data: table with the model name caption.
- **`layoutLineage(nodes, edges) -> {id, position:{x,y}}[]`:** columns by kind (file/source 0, staging 1, intermediate 2, final 3), rows by order within the column, spacing 220×80.
- **`monaco.ts`:** `loader.config({ monaco })` plus `self.MonacoEnvironment = { getWorker: () => new EditorWorker() }`, with `editor.worker?worker`. No CDN.
- **Status pills** under the artifact: "N tests passed" (light-mint), "N warnings" (light-brown), "N failed" (light-pink), "Writes only to <scratch> until approved" (light-blue).

- [ ] **Step 1: Write failing tests** (`vi.mock('@monaco-editor/react')` to render a `<pre>`; stub `ResizeObserver`):

```tsx
test('stepper breathes only while working', …)       // status working → current has class breathing; waiting → no breathing class
test('tabs follow stage and switch freely', …)
test('empty tab explains when it fills', …)
test('sql tab lists models and shows selected sql', …)
test('lineage renders created nodes as created', …)  // data-status="created" on node element
test('tests tab pills count statuses', …)
// layoutLineage.test.ts
test('columns by layer, rows by order', …)
```

- [ ] **Step 2:** Run `npm --prefix frontend run test -- src/build/workspace`. Expected: FAIL.
- [ ] **Step 3:** Implement, and mount `<Workspace>` in `BuildScreen`.
- [ ] **Step 4:** Rerun. Expected: PASS.
- [ ] **Step 5: Commit** `feat(frontend): workspace stepper and artifact tabs`.

---

### Task 9: Browser smoke test, production-build check and visual pass

**Files:**
- Create: `frontend/playwright.config.ts`, `frontend/e2e/build-flow.spec.ts`
- Modify: `frontend/README.md` (how to run against the real backend, in mock mode, and the e2e)

**Interfaces:**
- **Playwright config:** chromium only. `webServer`: `npm run dev:mock -- --port 5174`. `baseURL` `http://127.0.0.1:5174`.
- The e2e stubs `/api/llm/providers` (groq configured) and `/api/connections` (one connection) with `page.route`.

- [ ] **Step 1: Write the e2e:**

```ts
test('mock build: describe → review → approve → schedule', async ({ page }) => {
  // choose Groq + "local", type the request, Enter → "Ready to deploy" visible
  // Lineage/SQL/Tests tabs show content; press Approve and deploy → "Turn on the schedule"
  // choose Hourly → Turn on schedule → "Deployed. Next refresh in one hour." visible; stepper Schedule is done
})
test('data sources shows service-down sentence when API fails', …)   // route /api/connections → abort
```

- [ ] **Step 2:** Run `npx --prefix frontend playwright install chromium`, then `npm --prefix frontend run e2e`. Expected: FAIL until the config and spec are wired, then PASS.
- [ ] **Step 3:** Production-build check:
  - Run `npm --prefix frontend run build`.
  - Then `grep -rl "Monthly revenue by region" frontend/dist`. Expected: **no match**, because the mock is not bundled.
  - Then `grep -rl "cdn.jsdelivr" frontend/dist`. Expected: no match.
- [ ] **Step 4: Visual pass.** Screenshot `/build` (at the review gate), `/sources` (with rows) and `/runs` at 1440×900 and 1024×768 with Playwright. Compare against `visual-style.html` (Daylight) and fix deviations in spacing, colour use and type. Keep the screenshots out of git.
- [ ] **Step 5:** Run the full frontend check: `npm --prefix frontend run typecheck && npm --prefix frontend run lint && npm --prefix frontend run test && npm --prefix frontend run e2e`. All must be clean.
- [ ] **Step 6: Commit** `test(frontend): browser smoke test of the mock build flow`.

---

## F1 exit check

- [ ] `npm --prefix frontend run typecheck && npm --prefix frontend run lint && npm --prefix frontend run test && npm --prefix frontend run e2e` → clean.
- [ ] With the backend running (`.venv/Scripts/python.exe -m uvicorn etl_studio.api.app:create_app --factory`) and `npm --prefix frontend run dev`:
  - Create, edit, test and toggle a data source in the browser.
  - Unconfigured providers show their missing variables.
- [ ] `npm --prefix frontend run dev:mock` → the full mock build flow works by mouse and by keyboard alone.

**Left for later phases:**
- Backend Phase 2 implements `/threads` and the SSE contract in Task 5. After that, run the e2e without mock mode against the real backend.
- Phase 3: edit SQL inside the Review gate (Monaco editable plus re-validation), the deploy cascade animation, and thread reload (`GET /threads/{id}`).
- Phase 4: Pipelines/Runs screens, and Settings.
- When the backend adds an upload endpoint: file upload into the data folder.
