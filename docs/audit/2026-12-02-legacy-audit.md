# Legacy Codebase Audit — Enterprise ETL Studio

**Date:** 2026-12-02 · **Commit audited:** `3bba2d3` (main) · **Method:** full read of every Python module, LangGraph wiring traced by hand. Nothing was executed (needs Snowflake + LLM credentials), so runtime claims are marked **[traced]** (derived from reading the control flow) or **[verify]** (depends on external behaviour I could not confirm).

---

## 1. What the product does today

A Streamlit chat app. The user describes a data transformation in plain English; a LangGraph pipeline then:

1. **Understands** the request (LLM → task summary, input tables, output table name)
2. **Fetches metadata** (`DESC TABLE`) and **sample rows** (`SELECT * LIMIT 5`) from Snowflake
3. **Generates SQL** (LLM), then **"SOP-validates"** it (a second LLM pass that reformats)
4. **Executes** the SQL against Snowflake and shows a preview
5. **Decomposes** the SQL's CTEs into staging tables (LLM → JSON)
6. **Creates a Snowflake Task DAG** for those tables and **resumes it on an hourly schedule**

The idea and the step sequence are sound. The implementation is not safe to build on — see below.

**Size:** ~2,500 lines of Python. 22 agent files, of which **13 are wired into the graph and 9 are dead code**. 7 of 11 utility modules are unused.

---

## 2. Critical findings (fix by design in the rewrite)

### C1. One "yes" runs the whole pipeline, including writes to Snowflake — **[traced]**
The "wait for user" gates don't wait. Each confirmation agent checks whether the **last user message ever sent** equals `"yes"`:
- `agents/post_metadata_confirmation_agent.py:33`, `agents/post_sample_confirmation_agent.py:33`, `agents/user_confirmation_agent.py:30`

After the user answers the first question with "yes", that message stays the last user message for the rest of the run, so every later gate approves itself in the same graph invocation. Tracing turn 2: confirm → metadata → (auto-yes) → samples → (auto-yes) → generate SQL → SOP rewrite → **execute DDL** → CTE split → **create + resume scheduled tasks** → complete. That is 12 node hops, under the recursion limit of 20.

**Net effect:** the user never sees or approves the SQL before it runs `CREATE OR REPLACE TABLE` and creates hourly Snowflake tasks.

### C2. The graph has no real pause mechanism; the first turn likely crashes — **[traced]**
- `run.py:67` passes `stop_condition` in the invoke config. **LangGraph has no such option**, so it is silently ignored.
- When awaiting confirmation without a "yes", `planner_router` returns `user_confirmation_agent` (`agents/planner_agent.py:41-45`). That agent changes nothing, so the router picks it again, in an endless loop until `recursion_limit=20` raises `GraphRecursionError`. `run.py` doesn't catch it.
- The correct LangGraph pattern (`interrupt()` + checkpointer + `thread_id`) is not used.

### C3. LLM-generated SQL runs with full app privileges and no guardrails
- `agents/sql_executor_agent.py:38` runs whatever SQL the LLM produced via `pd.read_sql`. The prompts tell the model to emit `CREATE OR REPLACE TABLE`, so **"preview" actually executes DDL** and can overwrite an existing table with an LLM-chosen name.
- No statement-type allowlist, no parsing, no dry-run, no sandbox schema, no least-privilege role.
- Prompt-injection surface: the user's text **and Snowflake sample rows** are interpolated directly into the prompts.
- Identifiers are f-string-interpolated into SQL everywhere (`USE DATABASE {db}`, `SELECT * FROM {fqdn}`, `DESC TABLE {fqdn}`), including table names guessed by the LLM.
- `str.replace(";", "")` on SQL (`sql_executor_agent.py:21`, `sql_logic_builder_agent.py:40`) corrupts any string literal that contains a semicolon.

### C4. Scheduled Snowflake tasks are created and resumed automatically
`agents/sql_task_graph_agent.py` builds `CREATE OR REPLACE TASK … SCHEDULE='1 hour'` on `COMPUTE_WH` and resumes every task. This is a recurring compute cost created without explicit approval (see C1). Also:
- Task names are unqualified, so they land in whatever database/schema the connection defaults to.
- Resume order: tasks are resumed in config order, so a root task is resumed before its children. In Snowflake, child tasks generally can't be resumed or changed while their root is running. **[verify]** Use `SYSTEM$TASK_DEPENDENTS_ENABLE(root)` instead.
- `SCHEDULE = '1 hour'`: check that this is accepted syntax; `'60 MINUTE'` or `USING CRON` are the safe forms. **[verify]**
- `depends_on` comes from LLM JSON. If it names a source table rather than a staging table, `AFTER` references a task that doesn't exist.

### C5. The output table name is lost at the end — **[traced]**
`InputUnderstandingAgent` stores `output_table_name`, but `CTEExtractorAgent` reads `final_table_name` (`cte_extractor_agent.py:25`), which is never set, so it always uses `"final_output"`. The executor creates the user's table; the scheduled DAG writes a different one.

---

## 3. High-severity findings

| # | Area | Finding | Where |
|---|------|---------|-------|
| H1 | Routing | Routing works by scanning a "requires/produces" registry. Keys set to `None` in the initial state count as present, and the order is implicit, so behaviour depends on which keys happen to be present or None. Very hard to reason about. | `agents/planner_agent.py:51-57` |
| H2 | Routing | The entry node re-runs on **every** turn and calls the LLM again. Its skip check needs `user_confirmation == "yes"`, which is only set later, so the table list and output name can change after the user confirmed them. | `input_understanding_agent.py:25` |
| H3 | State | State lives only in Streamlit `session_state`: lost on refresh, single process, no history. The graph is rebuilt on every message. | `run.py:41,61` |
| H4 | Snowflake auth | Password auth from env (`SNOWFLAKE_PASSWORD`), plus an `authenticator` env var. With `externalbrowser` SSO, every `get_snowflake_connection()` call opens a browser, which can't work on a server. A new connection is opened per table and per step. | `utils/snowflake_utils.py:9-19` |
| H5 | Table resolution | Every table is assumed to be in the default DB/schema from env. LLM-guessed names go straight to `DESC`/`SELECT` with no existence check. A table locator and clarification agents exist but aren't wired in. | `input_understanding_agent.py:22-23,67` |
| H6 | Data handling | Full state, including chat history, metadata and (in places) sample rows, is written to JSON files in the working directory (`test.json`, `state_with_sop.json`, `cte_extraction_state.json`, `task_graph_state.json`) and printed to stdout. Concurrent users overwrite each other's files. One snapshot is committed: `agents/task_graph_state.json`. `state_logs/` holds committed metadata and chat history. | `sop_validator_agent.py:89`, `sql_logic_builder_agent.py:53`, `cte_extractor_agent.py:69`, `sql_task_graph_agent.py:95` |
| H7 | Error handling | Nodes raise `ValueError` mid-graph (`sql_logic_builder_agent.py:30`, `sop_validator_agent.py:28`, `sql_executor_agent.py:18`) with nothing to catch it, so the user sees a Streamlit traceback. | — |

## 4. LLM layer

- **Azure OpenAI isn't supported at all.** Five other providers are imported eagerly: Groq, Together, Fireworks, OpenAI, Anthropic. All five SDKs must be installed for the module to import. `from langchain.chat_models import ChatOpenAI` is a deprecated import path.
- The provider comes from an oddly named env var `LLM_PROVIDER_groq`, defaulting to `"together"` (`utils/llm_provider.py:25`). Groq keys are inconsistent: `GROQ_API_KEY_2` here, `GROQ_API_KEY` in `llm/chat_engine.py`.
- A single global `model` is created **at import time** (`llm_provider.py:66`), so a bad key crashes the import of every agent.
- No timeouts, retries, fallback provider, token budgeting or cost tracking.
- JSON comes back as raw text and is cleaned with regex (`input_understanding_agent.py:53`, `cte_extractor_agent.py:47-55`). The unused `utils/llm_utils.py` already shows the better pattern: `with_structured_output(PydanticModel)`.
- CTE extraction, a deterministic parsing problem, is delegated to the LLM. A SQL parser (e.g. `sqlglot`) can do this reliably and build the dependency DAG in code.
- The "SOP validator" is a second LLM rewrite told to "keep logic exactly the same", but it validates nothing. It can silently change logic, and there is no diff shown to the user.

## 5. Medium / hygiene

- **Dead code:**
  - Agents: `clarification_agent`, `clarification_handler_agent`, `csv_uploader_agent`, `db_schema_selector_agent`, `refined_prompt_builder_agent`, `scheduler_agent`, `table_locator_agent`, `user_approval_agent`, `user_input_agent`
  - Utils: `utils/agent_runner.py`, `approval_ui.py` (empty), `email_utils.py`, `knowledge_graph_service.py`, `vector_search_service.py`, `llm_utils.py`, `llm/chat_engine.py`
  - Also `streamlit_app/` (empty)
- `requirements.txt` is a raw `pip freeze`: 108 pins, mostly transitive, with `tabulate` unpinned. LangChain 0.3 / LangGraph 0.3 era.
- `.devcontainer` points to `streamlit_app/run.py` (which doesn't exist), uses Python 3.11, and launches with **CORS and XSRF protection disabled**.
- Logging is `print()` with emoji. No log levels, no correlation IDs.
- **No tests at all.**
- `describe_table_full` upper-cases the whole FQDN (`snowflake_utils.py:32`), which breaks quoted mixed-case identifiers.
- `CTEExtractorAgent` treats a table with no `is_final_table` flag as final (`cte_extractor_agent.py:50`, default `True`).
- Git history contains a committed virtualenv (`ai_etl/`), which bloats every clone. Cleaning it means rewriting history; that's optional and needs team agreement.

## 6. What is worth keeping

| Keep | Why |
|------|-----|
| The 6-step product flow (§1) | It's the right shape for the product |
| SQL-generation prompt rules (`sql_logic_builder_agent.py:94-104`) | Captures hard-won Snowflake dialect lessons |
| Table locator + clarification concept (dead code today) | Needed: table resolution with disambiguation |
| DB/schema selector concept | Needed: don't hardcode the env default |
| CSV → Snowflake upload (`write_pandas`) | Plausible feature for the new version |
| User-chosen schedule (`scheduler_agent.py`) | Better than the hardcoded `'1 hour'` |
| Structured-output pattern (`llm_utils.py`) | The right way to get JSON from the LLM |
| Email-on-completion | Optional notification feature |

## 7. Recommendations for the rebuild (direction, not a design)

1. **Backend/frontend split:** a Python API (FastAPI) that owns the LangGraph run, and a React frontend that talks to it over REST, with SSE or WebSocket for step progress and streamed tokens.
2. **Real human-in-the-loop:** LangGraph `interrupt()` at each approval gate, a persistent checkpointer (SQLite for dev, Postgres for prod) and one `thread_id` per session. Approvals become **explicit API actions**, for example `POST /runs/{id}/approve {step, edits}`, not the chat text "yes".
3. **Explicit graph:** typed state (Pydantic/TypedDict) and explicit edges, replacing the requires/produces scan.
4. **SQL safety layer:** parse every generated statement with `sqlglot`, allowlist statement types per step, preview with `SELECT … LIMIT` (never by running DDL), write only to a configured target schema, use a least-privilege service role, and require explicit approval before any write or task creation.
5. **Deterministic DAG:** derive staging tables and dependencies from the parsed CTEs in code. Create tasks qualified by DB/schema, suspended, and enable them only after approval.
6. **LLM gateway:** one provider interface with **Azure OpenAI and Groq** adapters, config-driven model choice per step, structured outputs, timeouts, retries and cross-provider fallback. Models are created lazily, not at import time.
7. **Snowflake access:** key-pair or OAuth authentication for the service, a connection pool, and identifiers quoted and validated.
8. **Observability:** structured logs, optional LangSmith tracing, and an audit log of every SQL statement executed and who approved it. No state dumps to disk.
9. **Tests from day one:** node-level tests with a fake LLM and a fake Snowflake, plus golden tests for SQL parsing and DAG building.

## 8. Open decisions (needed before design)

1. **Azure OpenAI vs Groq:** how do the two split? (a) per-step routing, e.g. Groq for fast extraction and Azure for SQL generation; (b) primary plus fallback; (c) the user picks in the UI; or (d) a mix of these.
2. **Users and deployment:** single team tool or multi-user with SSO? Hosted where (Azure)? This decides auth, persistence and Snowflake identity.
3. **Snowflake identity:** a shared service account, or each user's own credentials and role?
4. **Scope of v1:** keep CSV upload? Keep Task DAG scheduling, or stop at "create table"?
5. **Frontend stack:** Vite + React + TypeScript assumed. Any required component library or MathCo design system?
