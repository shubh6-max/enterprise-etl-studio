# ETL Studio Revamp — Design

**Date:** 2026-12-02 · **Status:** draft for approval · **Supersedes:** the Streamlit app on `main` (audited in `docs/audit/2026-12-02-legacy-audit.md`)

Decisions marked **(owner)** were made by the project owner. Decisions marked **(call)** are the designer's proposals, accepted with the overall design unless the owner objects.

---

## 1. Intent

ETL Studio is a POC that should **replace a data engineer's end-to-end pipeline work at production quality**. A user describes a transformation in plain English. The app then:
- lands the source files;
- finds and profiles the data;
- designs, builds, tests and reviews the pipeline;
- deploys and schedules it after explicit human approval;
- monitors it, explains failures, proposes fixes and handles change requests.

The legacy app demonstrated the idea but cannot be trusted: a single "yes" runs generated DDL and creates scheduled tasks with no review (audit C1–C5). This is a **complete rewrite**. Legacy code is reference material only.

## 2. Goals, non-goals, anti-goals

**Goals (v1)**
- Full lifecycle: ingest → discover → profile → design → build → test → review → deploy → schedule → monitor → troubleshoot → change.
- Mandatory human approval before any write to a target schema or schedule, enforced in code. The scratch area is exempt (§6.5).
- **v1 runs on local SQL Server only (owner).** The adapter interface is designed for **Snowflake** too, and the Snowflake design here (§6.4) is kept so it can be built next without reworking v1. The Snowflake adapter, cloud storage and "Retarget to Snowflake" are **v2**.
- Two LLM providers, **Azure OpenAI** and **Groq**, chosen by the user in the UI.
- A polished React UI in the MathCo brand ("Daylight" direction) with deliberate motion.
- Built to production standards: typed, tested, observable, auditable.

**Non-goals (v1)**
- SSO, multiple tenants, role-based permissions. Every action is still attributed to a user ID, so SSO can be added later.
- Dev → prod promotion across environments. v1 deploys to one configured target schema per connection.
- Connectors to live systems (databases, SaaS APIs). Sources are files, or tables already in the target.
- Snowflake, cloud storage (Azure Blob/S3), and retargeting pipelines to Snowflake. Designed for, built in v2.
- Hand-written incremental `MERGE` pipelines. Incremental behaviour comes from Snowflake Dynamic Tables.
- dbt export, Teams alerts, cloud hosting of the app itself.

**Anti-goals (failure even if it "works")**
- Any write to a target (DDL, DML, task or schedule) without an explicit approval recorded for that exact version.
- The LLM being able to skip a lifecycle stage, a test or a gate.
- Silent logic changes. No step may rewrite SQL without showing a diff and re-running tests.
- Presenting a pipeline validated only on local SQL Server as production-ready on Snowflake.
- A UI that looks like a generic AI chat template.

## 3. Constraints

- **Language/runtime:** Python 3.12 (shared `.venv`, see `CLAUDE.md`); Node LTS for the frontend.
- **Data:** test data is fictional or demo data, restored from local SQL Server backups. No masking is needed in v1, but every connection has a "send sample rows to the LLM" switch for future real data. **When the switch is off (call)**, only metadata and aggregate counts reach the LLM: no sample rows, no min/max or distinct values, no query results. Data Explorer still shows results to the user, but the LLM sees only the schema and the row count.
- **Team and timeline (owner):** built by two people (owner + Claude), no fixed demo date.
- **Runtime (call):** the POC runs on one machine. The acting user's name comes from a setting and is sent with every request, then recorded on approvals and in the audit log. Local schedules, the monitor and alerts run only while the backend is up, which is acceptable for v1. Snowflake schedules (v2) won't depend on the app being up.
- **Policy:** Groq is an external endpoint. Before any real use, confirm with MathCo IT that Groq (and the Azure OpenAI resource used) are approved endpoints (https://helpdesk.mathco.com).
- **Brand:** MathCo palette and Graphik / Graphik Compact only. The Graphik **web** licence is unconfirmed (see §10).
- **Secrets:** read from environment or `.env` only. Never stored in the app database in plain text or in git.

## 4. Approaches considered

| Decision | Options | Chosen |
|---|---|---|
| Agent architecture | **A** pure LLM supervisor routes everything · **B** supervisor plus a fixed lifecycle subgraph with gates it cannot bypass · **C** fixed workflow only, no free conversation | **B (owner).** A cannot guarantee production gates; C fails the "supervisor answers relevant questions" requirement. |
| Source scope | 1 data already in target · 2 also files in cloud storage · 3 also live systems | **2 (owner).** 3 is a connector product in itself. |
| Deployed pipeline form | a tables + Tasks with hand-built ordering/incremental logic · b Dynamic Tables for transforms, Tasks/`COPY INTO` for loading · c dbt project in git | **b (owner).** Least custom orchestration code. Snowflake provides ordering, incremental refresh and refresh history. |
| Targets | Snowflake only · Snowflake + local SQL Server | **Both (owner)**, behind one adapter interface. **v1 builds local SQL Server only (owner)**; Snowflake is v2. |
| Main UI layout | A chat + workspace panel · B wizard + assistant drawer · C pipeline canvas + chat dock | **A (owner).** |
| Visual direction | A Split ink · B Daylight · C Night | **B Daylight (owner).** |

## 5. System overview

```
React app (Vite/TS) ──REST + SSE──► FastAPI ──► LangGraph runtime ──► Target adapters ──► Snowflake | SQL Server
                                         │              │
                                         │              └─► LLM gateway ──► Azure OpenAI | Groq
                                         └─► App DB (SQLite → Postgres-ready): registry, versions,
                                             approvals, runs, audit log, LangGraph checkpoints
                                         └─► Scheduler (local target) · Monitor poller · Notifier (email)
```

**Repo layout (call):** a monorepo with `backend/` and `frontend/`. Legacy code moves to `legacy/` until v1 reaches parity, then is deleted. Committed runtime state (`state_logs/`, `agents/task_graph_state.json`) is removed.

## 6. Backend

### 6.1 Stack (call)
FastAPI, LangGraph + LangChain (current stable releases at build time, pinned), Pydantic v2 models for all state and API payloads, SQLAlchemy 2 for the app DB, `sqlglot` for SQL parsing/transpiling/lineage, `snowflake-connector-python`, `pyodbc` (ODBC Driver 18) for SQL Server, `pyarrow` for Parquet/CSV handling, APScheduler for local scheduling, `structlog` for JSON logs, LangSmith tracing optional via env.

### 6.2 Graph structure

```
user msg ─► Scope guard ─► Supervisor ─┬─► Q&A: Data Explorer · SQL Helper · Pipeline Status   (answer, end turn)
                                       ├─► Build lifecycle subgraph (new pipeline)
                                       ├─► Change lifecycle (existing pipeline → re-enters at Design with current version as base)
                                       └─► Operate: Troubleshooter (on a failed run)
```

- **Scope guard + Supervisor:** a single LLM call with structured output that returns `{in_scope, intent, target_pipeline_id?, reply_if_out_of_scope}`. In scope means questions or actions about the connected data, pipelines, SQL, ETL/data-engineering concepts, and this app. Anything else gets a short, polite decline and no further routing. The supervisor **only chooses an entry point**. It cannot call deploy or skip stages.
- **Lifecycle subgraph:** explicit edges, in order. Stages are listed in 6.3. Each stage reads and writes typed fields on `PipelineDraft` (Pydantic). There is no "requires/produces" scanning.
- **Gates** use LangGraph `interrupt()` with a persistent checkpointer (`SqliteSaver`, Postgres-ready) keyed by `thread_id`. The UI resumes a gate through an API call with a structured decision. Chat text never resumes a gate.
- **Self-correction loops:** if validation or tests fail, the SQL Builder gets up to **3** automatic retries with the error as context. After that it stops and asks the user (interrupt).

### 6.3 Agents and tools
**Agent** = LLM reasoning with tools. **Tool** = deterministic code. Each agent returns a Pydantic model through `with_structured_output`.

| Stage / role | Kind | Responsibility | Key tools |
|---|---|---|---|
| Scope guard + Supervisor | agent | Scope check, intent, entry point | — |
| Data Explorer | agent | Answers questions about connected data | catalog search, read-only `SELECT` (allowlisted, row-limited) |
| SQL Helper | agent | Explains or drafts SQL; never executes | sqlglot validate |
| Pipeline Status | agent | Answers questions about pipelines and runs | registry + run-history queries |
| 1 Requirements Analyst | agent | Turns the request into a `PipelineSpec` (goal, outputs, grain, keys, freshness, assumptions); asks clarifying questions via interrupt | — |
| 2 Ingestion | agent | For file sources: lists files, infers schema, proposes landing tables and load config, including the **load mode** (call): **append** (default; files already loaded are tracked and skipped) or **replace** (each load is a full snapshot). The Requirements Analyst asks for the mode when the request doesn't make it clear. For profiling and tests, files are loaded into **scratch** landing tables. | storage listing, Parquet/CSV schema inference, file-load ledger |
| 3 Source Discovery | agent | Resolves source tables in the target catalog; disambiguates via interrupt | catalog search (INFORMATION_SCHEMA), fuzzy match |
| 4 Data Profiler | tools + agent | Tools compute row counts, null %, distinct counts, key uniqueness, value ranges and join-key match rates; the LLM summarises risks | profiling SQL per adapter |
| 5 Pipeline Designer | agent | Layered model plan (staging → intermediate → final), joins, grain, freshness per layer | — |
| 6 SQL Builder | agent | One `SELECT` per model in the target dialect | dialect rules per adapter |
| 7 Validator | tool | Parses with sqlglot in the target dialect; statement allowlist; checks every referenced object exists; dry-run (`EXPLAIN`) | adapter.explain |
| 8 Test Engineer | agent + tools | Generates data-quality tests (not-null, unique, relationships, accepted values, row-count bounds, custom); builds models into a scratch area and runs the tests | adapter.build_scratch, adapter.run_test |
| 9 Reviewer | agent | Checks SQL against the spec and lists findings (it does **not** rewrite SQL) | — |
| **Gate: Review** | interrupt | Approve · request changes (feedback goes back to Design/SQL) · edit SQL directly (re-validated and re-tested) | — |
| 10 Deployer | tools | Creates landing objects + models via the adapter; schedules start **disabled**. **Stable object names (call):** a new version or a rollback replaces the same-named objects in place, so downstream consumers can rely on the final table name. The Review gate lists which objects will be rebuilt. | adapter.deploy |
| **Gate: Enable** | interrupt | User picks the schedule/freshness and turns it on | adapter.enable |
| Documentation & Lineage | tools + agent | Column-level lineage (sqlglot), model docs | sqlglot lineage |
| Ops Monitor | tool (poller) | Polls run history, computes status/freshness, **runs the pipeline's data-quality tests after every completed run (call)**, raises alerts on failure, staleness or a failing test | adapter.run_history, adapter.run_test |
| Troubleshooter | agent | Diagnoses a failed run (error, schema drift, recent version changes) and proposes a fix as a **new version** that re-enters at Validator → Tests → Review gate | adapter.describe, diff tools |

**Legacy mapping:** see the audit §6 and the brainstorm. All six legacy confirmation/clarification agents are replaced by gates. `sop_validator` and the LLM `cte_extractor` are retired.

### 6.4 Target adapters
One interface (`TargetAdapter`): `catalog_search`, `describe`, `sample`, `profile`, `explain`, `load_files`, `build_scratch`, `clean_scratch`, `run_test`, `deploy`, `undeploy`, `enable/disable`, `run_now`, `run_history`. Dialect is supplied to the SQL Builder prompt and to the Validator. **v1 implements the Local SQL Server column only**; the Snowflake column is the v2 target the interface must not preclude.

**Retarget to Snowflake (v2, call):** pipeline versions belong to one target. Retargeting creates a new version for the Snowflake connection: SQL is transpiled with sqlglot and the version goes through Validator → Tests → Review again. Only a version that passed on Snowflake may be labelled production-ready.

| | Snowflake (v2) | Local SQL Server (v1) |
|---|---|---|
| Dialect | Snowflake | T-SQL |
| Auth | Service user, **key-pair** (call) | SQL login or Windows auth from env |
| File landing | External stage + `COPY INTO` landing tables; a Task schedules reloads | Python loader (pyarrow → `pyodbc` with `fast_executemany`) from a local folder |
| Transforms | **Dynamic Tables** with `TARGET_LAG` (the final layer uses the user's freshness; upstream layers use `DOWNSTREAM`) | Plain tables rebuilt per run in dependency order, built into a temp name and swapped |
| Scheduling | Snowflake (target lag + load task) | APScheduler in the backend, job store in the app DB |
| Run history | Dynamic Table refresh history + task history | App DB `runs` table |
| Scratch area for tests | A `<schema>_SCRATCH` schema | A `scratch` schema |

**Snowflake permissions (call):** the service role reads the source databases/schemas and can create/alter tables, dynamic tables, stages, file formats and tasks **only** in the configured target schema and its scratch schema, plus `USAGE` on one warehouse. The builder supplies the admin setup SQL as a deliverable.

### 6.5 SQL safety layer (applies to every statement executed)
1. Parse with sqlglot in the target dialect. Statements that don't parse are rejected.
2. Per-operation allowlist. Exploration and profiling allow `SELECT` only, with a forced row limit. Scratch builds and file loads for profiling/tests allow create/replace/insert in the **scratch schema only**. Deploy allows only the objects in the approved version, in the target schema.
   - **Scratch is exempt from approval (call):** it is isolated, owned by the app, and cleaned up per thread. Approval gates every write to the target schema and every schedule change. The UI wording "nothing has been written yet" refers to the target.
3. Identifiers are validated and quoted by the adapter; values are passed as bound parameters. No string interpolation of user or LLM text into SQL outside the parsed and validated statement.
4. Deploy refuses to run unless the approval record matches the **content hash** of the version being deployed.
5. Every executed statement is written to `audit_log`: hash, text, operation, connection, user, approval ID, duration, outcome.

### 6.6 LLM gateway
- Providers: `azure_openai` (`AzureChatOpenAI`: endpoint, deployment, API version from env) and `groq` (`ChatGroq`). Model or deployment names come from config, not code.
- The provider is chosen **per conversation** in the UI and stored on the thread. It can be changed between messages.
- Clients are created lazily (nothing at import time); timeout 60 s, 2 retries with backoff.
- **No silent cross-provider fallback (call).** That would override the user's choice. On failure the UI shows the error with a one-click "retry with the other provider".
- Token usage is recorded per call (thread, stage, provider) for cost visibility.
- Sample rows are included in prompts only when the connection's "send sample rows to the LLM" switch is on.

### 6.7 App database (SQLite in v1; schema portable to Postgres)
Tables:
- `users` (stub)
- `connections` (type, non-secret config, secret **env var names**, sample-row switch)
- `threads`
- `pipelines`
- `pipeline_versions` (spec, models + SQL, tests, lineage, docs, content hash, status)
- `approvals` (gate, version hash, user, timestamp, decision, comment)
- `deployments`
- `runs` and `run_steps`
- `alerts`
- `audit_log`
- LangGraph checkpoint tables

Rollback redeploys an earlier version **through the Review gate**, since it is just another version.

### 6.8 API
- `POST /threads` `{provider, connection_id}` · `GET /threads/{id}`
- `POST /threads/{id}/messages` `{text}` → **SSE stream**
- `POST /threads/{id}/gates/{gate_id}` `{decision: approve|changes|edit, comment?, edited_sql?, schedule?}` → SSE stream
- `GET /pipelines` · `GET /pipelines/{id}` · `GET /pipelines/{id}/versions` · `POST /pipelines/{id}/{run|pause|resume}` · `POST /pipelines/{id}/rollback` `{version}` (opens a Review gate)
- `GET /runs?pipeline_id=&status=`
- `GET/POST/PATCH /connections` · `POST /connections/{id}/test`
- `GET /llm/providers` (configured and available)

**SSE event types:** `message.delta`, `message.done`, `stage.started`, `stage.completed`, `stage.failed`, `artifact.updated` (`spec|sources|profile|design|sql|tests|review|lineage|data`), `gate.opened`, `gate.resolved`, `error`.

### 6.9 Notifications
Email (SMTP settings from env) on run failure and stale freshness. Alerts are stored in `alerts` and shown in the UI.

### 6.10 Quality bar
- `ruff` + `mypy --strict` on backend packages; pytest.
- Unit tests for every agent use a fake chat model (no keys needed).
- Adapter integration tests run against a SQL Server container. Snowflake integration tests are opt-in via env.
- Golden tests cover the Validator allowlist, lineage and DAG ordering.
- Structured logs include `thread_id` and `run_id` on every line.

## 7. Frontend

### 7.1 Stack (call)
Vite + React + TypeScript (strict), React Router, TanStack Query (server state), Zustand (UI state), `@microsoft/fetch-event-source` (or equivalent) for SSE, React Flow (`@xyflow/react`) for lineage graphs, Monaco editor for SQL viewing/editing and diffs, Motion (framer-motion) for animation, Radix UI primitives for accessible menus/dialogs/tabs. Styling uses Tailwind with the brand tokens below as the only theme values. Vitest + Testing Library, Playwright for e2e against a mocked API.

### 7.2 Screens

```
┌ rail ┬──────────── conversation ────────────┬──────────── workspace ─────────────┐
│ ◆    │ Pipeline title · provider · target   │ Requirements ● Sources ● … ◉ Review │
│ ＋   │ user / agent messages (streamed)     │ tabs: Spec · Sources · Profile ·    │
│ ≋    │ stage cards                          │       Lineage · SQL · Tests · Data  │
│ ◷    │ ┌ Gate card (peach) ┐                │ ┌ artifact (lineage / Monaco / …) ┐ │
│ ⛁    │ │ Approve · Changes │                │ └─────────────────────────────────┘ │
│ ⚙    │ input                                │ status pills                        │
└──────┴──────────────────────────────────────┴─────────────────────────────────────┘
```

- **Build** (layout A, owner): conversation left, workspace right, lifecycle stepper on top. The workspace tab follows the active stage but can be switched freely. The gate card appears in the conversation and is mirrored by actions in the workspace.
- **Pipelines** (ops, from the approved mockup):
  - KPI strip: total pipelines, failing, stale, run success rate over 7 days.
  - Table: status, last run, freshness against target.
  - Row actions: run now, pause/resume, open in builder, versions, roll back.
  - A failed run opens a side panel with the Troubleshooter's diagnosis and a "Review fix" action, which opens the builder at the Review gate.
- **Pipeline detail:** versions with diffs, lineage, runs, docs.
- **Runs:** all runs, filterable, with row counts per model.
- **Data sources:** connections (target + file location), connection test, sample-rows switch. In v1 the file location is a local folder; users can point at the folder or **upload files** into it by drag and drop (call).
- **Settings:** default LLM provider, alert email recipients.
- **Provider and target pickers** live in the conversation header (per thread).

### 7.3 Visual system — "Daylight" (owner)
- **Surfaces:**
  - Rail: Refined Purple `#220047` with the peach MathCo symbol (symbol-only is the approved usage for app icons).
  - Conversation: white.
  - Workspace backdrop: the brand light grain gradient (`New_Gradient-02.jpg`), with artifacts on white.
- **Ink:** `#220047` for all text. Never pure black.
- **Accent:** Peach `#FFA497` means **"your turn"** and nothing else: gate cards, the current step, the active tab underline.
- **Status:** light tints with purple text (contrast pairs tested in the brand guide).
  - Pass/created: Light Mint `#B3EEE1` (Mint `#2ECDAA` for dots and lines).
  - Fail: Light Pink `#FFC5CF` (Pink `#FB5B66` for dots and lines).
  - Running: Light Blue `#C9DEF4` (Blue `#478BDB`).
  - Warning: Light Brown `#EBE3D6`.
- **User message bubble:** Light Blue.
- **Type:** Graphik Compact for headings, buttons, labels and step names; Graphik for body text; a monospace font for SQL only. Sentence case throughout. No right-aligned text.
- **Framing:** neuron-grid corner marks in peach frame the active artifact.
- **Motion:**
  - **One signature moment:** the **deploy cascade**. After approval, a peach pulse travels along the lineage edges from source → staging → final, and each node turns mint as it is created, driven by real deploy events.
  - **Ambient motion only while an agent is working:** the current step "breathes". It stops when input is needed.
  - **Everything else responds to user actions:** 180 ms panel transitions, in-place diff expansion, streamed text.
  - `prefers-reduced-motion` disables all motion.
- **Accessibility:** visible keyboard focus, full keyboard operation of gates, WCAG AA contrast minimum.
- **Reference mockups:** `.superpowers/brainstorm/877-1796198498/content/` (`main-layout.html`, `operations.html`, `visual-style.html`). Local only, not committed.

## 8. Test environment
- **Local target:** SQL Server Developer Edition (local install or Docker) with the owner's fictional/demo backups restored.
- A dev script exports chosen tables to Parquet in a local folder. That folder acts as the "bucket" for local runs, exercising the full ingest → transform flow.
- Restored databases are read-only **sources**. Pipelines write to a dedicated target database/schema on the same server, plus its `scratch` schema.
- **Snowflake dev (v2):** the same Parquet files uploaded to cloud storage behind an external stage. Before any pipeline is called production-ready, it must pass on Snowflake (anti-goal 4).

## 9. Build order (call — refined in the implementation plan)
**v1 (local SQL Server):**
1. Foundations: repo split, config, app DB, LLM gateway, adapter interface + SQL Server adapter, safety layer, test harness, local SQL Server + Parquet export dev script.
2. Build lifecycle end-to-end on local SQL Server, with gates and SSE; minimal UI.
3. Full Build UI (Daylight, stepper, artifacts, deploy cascade).
4. Operations: scheduler, monitor + post-run tests, alerts, Pipelines/Runs screens, Troubleshooter, change flow, rollback.
5. Q&A specialists, docs/lineage, hardening.

**v2:** Snowflake adapter (stages, `COPY INTO`, Dynamic Tables, history), cloud storage, Retarget to Snowflake.

## 10. Open items
- **Graphik web licence:** confirm with the MathCo brand/design team that Graphik may be embedded as a web font. If not, choose an approved substitute.
- **Endpoint approval:** confirm Groq and the Azure OpenAI resource with MathCo IT.
- **v2 only:** which cloud storage (Azure Blob/ADLS or S3), and whether a Snowflake storage integration exists or must be created by an admin. Also, who enables change tracking on source tables the app doesn't own (needed for incremental Dynamic Tables).

## 11. Left to the builder
Exact library versions; internal module layout; prompt wording; profiling SQL details; the scratch-schema clean-up policy; UI component breakdown; exact KPI definitions on the Pipelines page; error copy (following the voice rules: plain verbs, sentence case, say what happened and how to fix it).
