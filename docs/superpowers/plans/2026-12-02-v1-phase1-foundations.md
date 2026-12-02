# ETL Studio v1 — Phase 1: Foundations Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A tested backend foundation: config and logging, app database, SQL safety layer with audit log, a local SQL Server adapter, an LLM gateway (Azure OpenAI / Groq), a FastAPI service exposing health / providers / connections, and a dev script that exports restored tables to Parquet.

**Architecture:** A monorepo. The legacy app moves to `legacy/`, and the new Python package lives in `backend/src/etl_studio`. Every SQL statement sent to a target goes through `GuardedRunner`. The runner parses the statement with sqlglot, enforces the allowlist for the operation, executes it, and writes an `audit_log` row (including rejected statements). Adapters build SQL and run it only through the runner. LLM clients are created on demand from settings, never at import time.

**Tech Stack:** Python 3.12, FastAPI, Pydantic v2 + pydantic-settings, SQLAlchemy 2 + Alembic (SQLite), sqlglot, pyodbc (ODBC Driver 18 for SQL Server), pyarrow, structlog, langchain-core + langchain-openai + langchain-groq, pytest, ruff, mypy.

**Spec:** `docs/superpowers/specs/2026-12-02-etl-studio-revamp-design.md` (§3, §6.1, §6.4, §6.5, §6.6, §6.7, §6.8 partial, §6.10, §8, §9 step 1)

## Global Constraints

- Python runs **only** via `.venv/Scripts/python.exe` (3.12). Packages are installed with `uv pip install`; every dependency is declared in `backend/pyproject.toml`.
- Secrets live only in environment variables or `.env`. The app DB stores env-var **names** (e.g. `ETL_SQLSERVER_DSN`), never values. Logs and user-facing errors never contain a DSN, password or key.
- Every statement executed against a target goes through `GuardedRunner` and produces exactly one `audit_log` row: `ok`, `error` or `rejected`.
- READ is `SELECT` only, with a forced row limit. SCRATCH_WRITE touches the scratch schema only. DEPLOY requires an `approval_id` and touches only `approved_objects`.
- LLM clients use `temperature=0`, `timeout=60` s and `max_retries=2`, and are built lazily. Providers are `azure_openai` and `groq` only. There is **no** fallback between them.
- User-facing error text is one plain sentence stating what happened and how to fix it, in sentence case, with no stack traces.
- `ruff check`, `ruff format --check` and `mypy --strict backend/src` must be clean. Unit tests need no network, no API keys and no SQL Server. SQL Server tests carry `@pytest.mark.sqlserver`.
- Settings env prefix: `ETL_`.
- Branch: `feat/v1-foundations`.

## Review Focus

1. **Writes hidden inside reads.** `SELECT … INTO`, `EXEC`, `OPENROWSET`, `TRUNCATE` or `MERGE` in a READ must be rejected. → Task 4 `test_read_rejects_writes_and_escapes`.
2. **Batches.** `SELECT 1; DROP TABLE …` and `GO`-separated batches must be rejected, not partly executed. → Task 4 `test_rejects_multiple_statements`.
3. **Awkward or hostile identifiers.** Table names with spaces, or containing `]`, must be quoted safely. → Task 4 `test_quote_ident_*`, Task 6 integration `test_describe_table_with_space_in_name`.
4. **Secrets leaking through errors.** An unreachable server or a bad DSN must produce a message without `PWD=`/password text, both from the adapter and through the API. → Task 6 `test_connection_error_hides_secrets`, Task 8 `test_connection_test_endpoint_hides_secrets`.
5. **Choosing an unconfigured provider.** Selecting an LLM provider whose settings are missing gives a clear error naming the missing variables, not a crash at import. → Task 7 `test_get_chat_model_unconfigured_names_missing`, Task 8 `test_providers_endpoint_lists_missing`.

---

## Task 0 (owner, manual — prerequisite for integration tests only)

Unit tests in Tasks 1–9 do not need this. Run it before the `-m sqlserver` steps.

- [ ] Install **SQL Server 2022 Developer Edition** (free) and **Microsoft ODBC Driver 18 for SQL Server**.
- [ ] Restore the fictional/demo `.bak` backups (SSMS → Restore Database).
- [ ] Run `backend/scripts/sqlserver_setup.sql` (written in Task 6) as an admin. It creates database `ETL_STUDIO` with schemas `etl` (target), `scratch` and `fixture`, plus fixture tables and the `etl_studio_app` login.
- [ ] Set the user environment variable `ETL_SQLSERVER_DSN`, for example `Driver={ODBC Driver 18 for SQL Server};Server=localhost;Database=ETL_STUDIO;UID=etl_studio_app;PWD=<password>;TrustServerCertificate=yes`.

---

### Task 1: Repo restructure and backend skeleton

**Files:**
- Move: `agents/ core/ utils/ llm/ streamlit_app/ run.py requirements.txt .devcontainer/` → `legacy/` (with `git mv`)
- Delete: `state_logs/`, `agents/task_graph_state.json` (committed runtime state, audit H6)
- Modify: `.gitignore` (add `.codegraph/`, `data/`, `*.parquet`, `.env*` except `.env.example`)
- Create: `backend/pyproject.toml`, `backend/src/etl_studio/__init__.py`, `backend/tests/unit/test_smoke.py`, `.env.example`
- Modify: `CLAUDE.md` (add the commands below under "Commands")

**Interfaces:**
- Produces: importable package `etl_studio` with `__version__ = "0.1.0"`; the pytest marker `sqlserver`.

- [ ] **Step 1:** `git checkout -b feat/v1-foundations`, then do the moves and deletions above. Verify: `git status` shows renames into `legacy/` and deletions of the state files only.
- [ ] **Step 2: Write `backend/pyproject.toml`:**
  - project `etl-studio-backend`, `requires-python = ">=3.12,<3.13"`, src layout.
  - Runtime deps: `fastapi`, `uvicorn[standard]`, `pydantic>=2.9`, `pydantic-settings`, `sqlalchemy>=2.0`, `alembic`, `structlog`, `sqlglot`, `pyodbc`, `pyarrow`, `langchain-core`, `langchain-openai`, `langchain-groq`.
  - `[project.optional-dependencies].dev`: `pytest`, `pytest-cov`, `httpx`, `ruff`, `mypy`.
  - `[tool.pytest.ini_options]`: `testpaths=["backend/tests"]`, `markers=["sqlserver: needs local SQL Server (ETL_SQLSERVER_DSN)"]`, `addopts="-m 'not sqlserver'"`.
  - ruff: line length 100, rules `E,F,I,B,UP,S`, with `S101` ignored in tests.
  - mypy: `strict = true`.
- [ ] **Step 3: Write the failing smoke test**

```python
# backend/tests/unit/test_smoke.py
import etl_studio

def test_package_version() -> None:
    assert etl_studio.__version__ == "0.1.0"
```

- [ ] **Step 4:** Run `.venv/Scripts/python.exe -m pytest backend/tests/unit/test_smoke.py -q`. Expected: FAIL (`ModuleNotFoundError: etl_studio`).
- [ ] **Step 5:** Create `backend/src/etl_studio/__init__.py` with `__version__ = "0.1.0"`. Install with `uv pip install -e "backend[dev]"`.
- [ ] **Step 6:** Rerun the test. Expected: PASS. Then check that `.venv/Scripts/python.exe -m ruff check backend` and `.venv/Scripts/python.exe -m mypy backend/src` exit 0.
- [ ] **Step 7:** Add a "Commands" section to `CLAUDE.md` covering install, unit tests, `-m sqlserver`, ruff and mypy. Create `.env.example` listing every `ETL_*` variable from Task 2 with empty values.
- [ ] **Step 8:** Commit: `chore: move legacy app to legacy/, scaffold backend package`.

---

### Task 2: Settings and logging with secret redaction

**Files:**
- Create: `backend/src/etl_studio/config.py`, `backend/src/etl_studio/logging.py`
- Test: `backend/tests/unit/test_config.py`, `backend/tests/unit/test_logging.py`

**Interfaces:**
- Produces:
  - `class Settings(BaseSettings)` with env prefix `ETL_` and `.env` support. Fields:
    - `app_db_url: str = "sqlite:///./data/app.db"`
    - `acting_user: str = "local-user"`
    - `log_level: str = "INFO"`
    - `azure_openai_endpoint: str | None`, `azure_openai_api_key: SecretStr | None`, `azure_openai_api_version: str | None`, `azure_openai_deployment: str | None`
    - `groq_api_key: SecretStr | None`, `groq_model: str | None`
    - `llm_timeout_s: float = 60.0`, `llm_max_retries: int = 2`
  - `get_settings() -> Settings` (cached).
  - `redact_secrets(_: Any, __: str, event_dict: dict[str, Any]) -> dict[str, Any]` (a structlog processor).
  - `configure_logging(level: str) -> None` (JSON output, `redact_secrets` in the chain).

- [ ] **Step 1: Write failing tests**

```python
# test_config.py
def test_settings_read_prefixed_env(monkeypatch):
    monkeypatch.setenv("ETL_GROQ_MODEL", "some-model")
    monkeypatch.setenv("ETL_GROQ_API_KEY", "gsk_test")
    s = Settings()
    assert s.groq_model == "some-model"
    assert s.groq_api_key is not None and s.groq_api_key.get_secret_value() == "gsk_test"
    assert "gsk_test" not in repr(s)

def test_settings_defaults():
    s = Settings(_env_file=None)
    assert s.llm_timeout_s == 60.0 and s.llm_max_retries == 2 and s.acting_user == "local-user"

# test_logging.py
def test_redacts_secret_keys():
    out = redact_secrets(None, "info", {"event": "x", "dsn": "Server=a;PWD=p1", "api_key": "k", "rows": 3})
    assert out["dsn"] == "***" and out["api_key"] == "***" and out["rows"] == 3

def test_redacts_password_patterns_inside_text():
    out = redact_secrets(None, "error", {"event": "connect failed: Server=a;UID=u;PWD=hunter2;"})
    assert "hunter2" not in out["event"] and "PWD=***" in out["event"]
```

- [ ] **Step 2:** Run `.venv/Scripts/python.exe -m pytest backend/tests/unit/test_config.py backend/tests/unit/test_logging.py -q`. Expected: FAIL (import errors).
- [ ] **Step 3:** Implement both modules.
  - Keys to mask (case-insensitive substring match): `password`, `pwd`, `secret`, `key`, `token`, `dsn`.
  - Text pattern: `(?i)(pwd|password)=[^;]*` → `\1=***`. Apply it to every string value.
- [ ] **Step 4:** Rerun. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(backend): settings and secret-redacting logging`.

---

### Task 3: App database models and first migration

**Files:**
- Create: `backend/src/etl_studio/db/__init__.py`, `db/base.py`, `db/models.py`, `backend/alembic.ini`, `backend/migrations/env.py`, `backend/migrations/versions/0001_initial.py`
- Test: `backend/tests/unit/db/test_models.py`

**Interfaces:**
- Produces:
  - `make_engine(url: str) -> Engine`. For SQLite it sets `check_same_thread=False` and `PRAGMA foreign_keys=ON`.
  - `make_session_factory(engine: Engine) -> sessionmaker[Session]`
  - `class Base(DeclarativeBase)`
- ORM classes (string UUID primary key `id`; `created_at` with a UTC default where listed):
  - **`Connection`:** `name` (unique), `kind: str` (`"sqlserver"` | `"snowflake"`), `config: dict` (JSON), `send_sample_rows: bool = True`, `created_by`, `created_at`
  - **`Thread`:** `title`, `provider`, `connection_id` FK, `created_by`, `created_at`
  - **`Pipeline`:** `name`, `connection_id` FK, `status` (`draft` | `deployed` | `paused` | `failed`), `current_version_id` nullable, `created_by`, `created_at`
  - **`PipelineVersion`:** `pipeline_id` FK, `number: int`, `spec`, `models`, `tests`, `lineage`, `docs` (all JSON), `content_hash: str(64)`, `status`, `created_by`, `created_at`. `UniqueConstraint(pipeline_id, number)`.
  - **`Approval`:** `pipeline_version_id` FK, `gate` (`review` | `enable`), `content_hash`, `decision` (`approve` | `changes` | `edit`), `comment`, `decided_by`, `decided_at`
  - **`Deployment`:** `pipeline_version_id` FK, `approval_id` FK, `status`, `started_at`, `finished_at`, `error`
  - **`Run`:** `pipeline_id` FK, `pipeline_version_id` FK, `trigger` (`schedule` | `manual`), `status`, `started_at`, `finished_at`, `error`
  - **`RunStep`:** `run_id` FK, `model_name`, `status`, `rows_affected`, `started_at`, `finished_at`, `error`
  - **`Alert`:** `pipeline_id` FK, `run_id` nullable FK, `kind` (`failure` | `stale` | `test_failed`), `message`, `created_at`, `acknowledged_at`
  - **`AuditLog`:** `at`, `user`, `connection_id`, `operation`, `sql_hash: str(64)`, `sql_text`, `approval_id` nullable, `duration_ms`, `outcome` (`ok` | `error` | `rejected`), `error` nullable
  - **`LlmUsage`:** `at`, `thread_id` nullable, `stage`, `provider`, `model`, `input_tokens`, `output_tokens`
- There is no `users` table: users are recorded as strings (acting-user setting). A table arrives with SSO.

- [ ] **Step 1: Write failing tests**

```python
def test_migration_creates_all_tables(tmp_path):
    url = f"sqlite:///{tmp_path/'app.db'}"
    run_alembic_upgrade(url)            # helper in the test: alembic.command.upgrade(cfg, "head")
    names = set(sa.inspect(make_engine(url)).get_table_names())
    assert {"connections","threads","pipelines","pipeline_versions","approvals","deployments",
            "runs","run_steps","alerts","audit_log","llm_usage"} <= names

def test_version_number_unique_per_pipeline(session):
    # two PipelineVersion rows with same pipeline_id and number=1
    with pytest.raises(sa.exc.IntegrityError): session.commit()

def test_connection_config_roundtrips_json(session):
    c = Connection(name="local", kind="sqlserver", config={"dsn_env": "ETL_SQLSERVER_DSN"}, created_by="u")
    # add/commit/reload -> c.config["dsn_env"] == "ETL_SQLSERVER_DSN" and c.send_sample_rows is True
```

- [ ] **Step 2:** Run `.venv/Scripts/python.exe -m pytest backend/tests/unit/db -q`. Expected: FAIL.
- [ ] **Step 3:** Implement the models. Create `0001_initial.py` with `alembic revision --autogenerate` and review it by hand. `migrations/env.py` reads the URL from `Settings().app_db_url` unless `-x url=` is passed.
- [ ] **Step 4:** Rerun. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(backend): app database models and initial migration`.

---

### Task 4: SQL guard (parse, allowlist, row limit, quoting)

**Files:**
- Create: `backend/src/etl_studio/safety/__init__.py`, `safety/sql_guard.py`
- Test: `backend/tests/unit/safety/test_sql_guard.py`

**Interfaces:**
- Produces:
  - `class Operation(StrEnum): READ = "read"; SCRATCH_WRITE = "scratch_write"; DEPLOY = "deploy"`
  - `@dataclass(frozen=True) class GuardContext`: `dialect: str`, `target_schema: str`, `scratch_schema: str`, `target_database: str | None = None`, `approved_objects: frozenset[str] = frozenset()` (lower-case `schema.name`), `row_limit: int = 1000`
  - `class SqlRejected(Exception)`, with attribute `reason: str` (user-facing sentence)
  - `check_statement(sql: str, operation: Operation, ctx: GuardContext) -> str`. Returns the SQL to execute: normalised, with the row limit applied for READ.
  - `quote_ident(name: str, dialect: str) -> str`
  - `sql_hash(sql: str) -> str` (sha256 hex)
- **Rules:**
  - Exactly one statement, and it must parse.
  - Never allowed: `EXEC`/commands, `OPENROWSET`/`OPENQUERY`/`OPENDATASOURCE`, four-part names.
  - **READ:** `SELECT`, with CTEs and set operations; no `INTO`.
  - **SCRATCH_WRITE:** `SELECT … INTO`, `CREATE TABLE`, `DROP TABLE`, `INSERT`, `TRUNCATE`, but only on objects whose schema equals `scratch_schema` (and whose database, if given, equals `target_database`). Unqualified write targets are rejected. Reads from any schema are allowed.
  - **DEPLOY:** the same statement kinds, but every written object must be in `approved_objects`. If `approved_objects` is empty, all writes are rejected.

- [ ] **Step 1: Write failing tests**

```python
CTX = GuardContext(dialect="tsql", target_database="ETL_STUDIO", target_schema="etl",
                   scratch_schema="scratch", row_limit=100)

def test_read_allows_select_and_applies_row_limit():
    assert "TOP 100" in check_statement("SELECT id FROM fixture.orders", Operation.READ, CTX).upper()

def test_read_keeps_smaller_existing_limit():
    out = check_statement("SELECT TOP 5 id FROM fixture.orders", Operation.READ, CTX).upper()
    assert "TOP 5" in out and "TOP 100" not in out

def test_read_allows_cte_and_union():
    check_statement("WITH a AS (SELECT 1 AS x) SELECT x FROM a UNION ALL SELECT 2", Operation.READ, CTX)

@pytest.mark.parametrize("sql", [
    "INSERT INTO etl.t VALUES (1)", "UPDATE etl.t SET a = 1", "DELETE FROM etl.t",
    "DROP TABLE etl.t", "CREATE TABLE etl.t (a INT)", "TRUNCATE TABLE etl.t",
    "MERGE etl.t AS t USING fixture.s AS s ON t.id = s.id WHEN MATCHED THEN DELETE;",
    "EXEC sp_who", "SELECT * INTO scratch.copy FROM fixture.orders",
    "SELECT * FROM OPENROWSET(BULK 'C:\\x.csv', SINGLE_CLOB) AS f",
    "SELECT * FROM remote.db.dbo.t",
])
def test_read_rejects_writes_and_escapes(sql):
    with pytest.raises(SqlRejected): check_statement(sql, Operation.READ, CTX)

@pytest.mark.parametrize("sql", ["SELECT 1; DROP TABLE etl.t", "SELECT 1\nGO\nSELECT 2"])
def test_rejects_multiple_statements(sql):
    with pytest.raises(SqlRejected): check_statement(sql, Operation.READ, CTX)

def test_rejects_unparseable():
    with pytest.raises(SqlRejected): check_statement("SELEC FROM", Operation.READ, CTX)

@pytest.mark.parametrize("sql", [
    "SELECT * INTO scratch.stg_orders FROM fixture.orders", "DROP TABLE scratch.stg_orders",
    "CREATE TABLE scratch.t (a INT)", "INSERT INTO scratch.t SELECT 1",
    "DROP TABLE ETL_STUDIO.scratch.t",
])
def test_scratch_write_allows_scratch_schema(sql):
    check_statement(sql, Operation.SCRATCH_WRITE, CTX)

@pytest.mark.parametrize("sql", [
    "SELECT * INTO etl.stg_orders FROM fixture.orders", "DROP TABLE etl.t",
    "INSERT INTO dbo.t SELECT 1", "DROP TABLE OtherDb.scratch.t", "CREATE TABLE t (a INT)",
])
def test_scratch_write_rejects_other_schemas(sql):
    with pytest.raises(SqlRejected): check_statement(sql, Operation.SCRATCH_WRITE, CTX)

def test_deploy_allows_only_approved_objects():
    ctx = dataclasses.replace(CTX, approved_objects=frozenset({"etl.fct_revenue"}))
    check_statement("DROP TABLE etl.fct_revenue", Operation.DEPLOY, ctx)
    with pytest.raises(SqlRejected): check_statement("DROP TABLE etl.other", Operation.DEPLOY, ctx)

def test_deploy_rejects_everything_without_approved_objects():
    with pytest.raises(SqlRejected): check_statement("DROP TABLE etl.fct_revenue", Operation.DEPLOY, CTX)

def test_quote_ident_tsql_brackets():
    assert quote_ident("Order Lines", "tsql") == "[Order Lines]"

def test_quote_ident_escapes_closing_bracket():
    assert quote_ident("x]; DROP TABLE y --", "tsql") == "[x]]; DROP TABLE y --]"

def test_sql_hash_is_stable_sha256():
    assert sql_hash("SELECT 1") == hashlib.sha256(b"SELECT 1").hexdigest()
```

- [ ] **Step 2:** Run `.venv/Scripts/python.exe -m pytest backend/tests/unit/safety/test_sql_guard.py -q`. Expected: FAIL.
- [ ] **Step 3:** Implement.
  - Use `sqlglot.parse(sql, read=ctx.dialect)`; drop empty results. More than one expression → reject.
  - Classify by expression type. A `Select` with an `into` arg counts as a write.
  - Collect written tables from the statement's target (`Create`/`Drop`/`Insert`/`Into`/`TruncateTable`), and check their `db`/`catalog` parts.
  - Apply the row limit via the sqlglot limit API, then render in the dialect (T-SQL emits `TOP`).
  - `quote_ident` for `tsql` is hand-rolled (`[` + name.replace("]", "]]") + `]`); other dialects use `sqlglot.exp.to_identifier(name, quoted=True).sql(dialect)`.
  - Each `SqlRejected.reason` is a plain sentence, e.g. "Only SELECT statements are allowed here."
- [ ] **Step 4:** Rerun. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(safety): sql guard with per-operation allowlist`.

---

### Task 5: Guarded runner with audit log

**Files:**
- Create: `backend/src/etl_studio/safety/runner.py`
- Test: `backend/tests/unit/safety/test_runner.py`

**Interfaces:**
- Consumes: `check_statement`, `Operation`, `GuardContext`, `SqlRejected`, `sql_hash` (Task 4); `AuditLog`, `make_session_factory` (Task 3).
- Produces:
  - `class DbApiConnection(Protocol)`: `cursor()`, `commit()`, `rollback()`, `close()`
  - `@dataclass class StatementResult`: `columns: list[str]`, `rows: list[tuple[Any, ...]]`, `rowcount: int`, `duration_ms: int`
  - `class StatementFailed(Exception)`, with `reason: str` (user-facing, secrets redacted via the same pattern as Task 2)
  - `class GuardedRunner`:
    - `__init__(self, connect: Callable[[], DbApiConnection], ctx: GuardContext, session_factory: sessionmaker[Session], user: str, connection_id: str)`
    - `run(self, sql: str, operation: Operation, params: Sequence[Any] = (), approval_id: str | None = None) -> StatementResult`
    - `check(self, sql: str, operation: Operation) -> str`: guard only, audited with outcome `rejected` on failure
    - `raw_cursor(self) -> ContextManager[Any]`: internal, for adapter-fixed statements such as SHOWPLAN toggles; not audited
- **Behaviour:**
  - DEPLOY without `approval_id` → `SqlRejected("This change needs an approval before it can run.")`.
  - Writes commit; errors roll back.
  - Exactly one `AuditLog` row per `run`/`check` call.

- [ ] **Step 1: Write failing tests.** These use `sqlite3` as the DB-API connection, with `dialect="sqlite"` and `scratch` attached via `ATTACH ':memory:' AS scratch`.

```python
def test_read_returns_rows_and_audits_ok(runner, audit_rows):
    res = runner.run("SELECT 1 AS a", Operation.READ)
    assert res.columns == ["a"] and res.rows == [(1,)]
    (row,) = audit_rows()
    assert row.outcome == "ok" and row.operation == "read" and row.user == "tester"
    assert row.sql_hash == sql_hash(row.sql_text)

def test_rejected_statement_is_audited_and_not_executed(runner, audit_rows):
    with pytest.raises(SqlRejected): runner.run("DROP TABLE main.t", Operation.READ)
    assert [r.outcome for r in audit_rows()] == ["rejected"]

def test_execution_error_is_audited_and_wrapped(runner, audit_rows):
    with pytest.raises(StatementFailed) as e: runner.run("SELECT * FROM missing_table", Operation.READ)
    assert "missing_table" in e.value.reason
    assert audit_rows()[-1].outcome == "error"

def test_scratch_write_commits(runner):
    runner.run("CREATE TABLE scratch.t (a INT)", Operation.SCRATCH_WRITE)
    assert runner.run("SELECT COUNT(*) FROM scratch.t", Operation.READ).rows == [(0,)]

def test_deploy_requires_approval_id(runner, audit_rows):
    with pytest.raises(SqlRejected, match="approval"): runner.run("DROP TABLE main.t", Operation.DEPLOY)
    assert audit_rows()[-1].outcome == "rejected"

def test_statement_failed_reason_redacts_password():
    # connect() raising Exception("login failed Server=x;PWD=hunter2") -> StatementFailed.reason lacks "hunter2"
```

- [ ] **Step 2:** Run `.venv/Scripts/python.exe -m pytest backend/tests/unit/safety/test_runner.py -q`. Expected: FAIL.
- [ ] **Step 3:** Implement `GuardedRunner`. Open a connection per `run`. Measure duration with `time.perf_counter`. Store the **executed** (normalised) SQL text in the audit row.
- [ ] **Step 4:** Rerun. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(safety): guarded runner with audit log`.

---

### Task 6: Adapter interface and SQL Server adapter

**Files:**
- Create: `backend/src/etl_studio/adapters/__init__.py`, `adapters/base.py`, `adapters/sqlserver.py`, `adapters/registry.py`, `backend/scripts/sqlserver_setup.sql`
- Test: `backend/tests/unit/adapters/test_sqlserver_unit.py`, `backend/tests/integration/test_sqlserver_adapter.py`

**Interfaces:**
- Consumes: `GuardedRunner`, `StatementResult`, `StatementFailed` (Task 5); `GuardContext`, `Operation`, `quote_ident` (Task 4); `Connection` (Task 3).
- Produces (`adapters/base.py`):
  - `@dataclass(frozen=True) class TableRef(database: str | None, schema: str, name: str)`
  - `@dataclass class ColumnInfo(name: str, data_type: str, nullable: bool, ordinal: int)`
  - `@dataclass class TableInfo(ref: TableRef, columns: list[ColumnInfo], row_count: int | None)`
  - `@dataclass class ConnectionCheck(ok: bool, message: str, server_version: str | None = None)`
  - `class TargetAdapter(Protocol)`:
    - `dialect: str`
    - `test_connection() -> ConnectionCheck`
    - `catalog_search(query: str, limit: int = 20) -> list[TableRef]`
    - `describe(table: TableRef) -> TableInfo`
    - `sample(table: TableRef, n: int = 5) -> StatementResult`
    - `explain(sql: str, operation: Operation = Operation.READ) -> None`
  - Later phases extend the protocol (`load_files`, `build_scratch`, `deploy`, …); don't stub them now.
- Produces (`adapters/sqlserver.py`):
  - `class SqlServerConfig(BaseModel)`: `dsn_env: str` (pattern `^[A-Z_][A-Z0-9_]*$`), `target_database: str`, `target_schema: str = "etl"`, `scratch_schema: str = "scratch"`, `source_databases: list[str]`, `file_folder: str | None = None`
  - `class SqlServerAdapter`:
    - `__init__(self, config: SqlServerConfig, runner: GuardedRunner)`; `dialect = "tsql"`
    - `@classmethod from_connection(cls, conn: Connection, session_factory, user: str) -> SqlServerAdapter`. Builds `connect = lambda: pyodbc.connect(os.environ[config.dsn_env], timeout=10)`.
- **Behaviour:**
  - `catalog_search` queries `<db>.INFORMATION_SCHEMA.TABLES` for each configured source database, plus the target database, with `TABLE_NAME LIKE ?` (bound parameter `%query%`).
  - `describe` and `sample` raise `ValueError("Database X is not configured as a source for this connection.")` for any other database.
  - All identifiers go through `quote_ident`.
  - `explain` guards the statement with `runner.check(sql, operation)`, then on `runner.raw_cursor()` runs `SET SHOWPLAN_XML ON`, the statement, and `SET SHOWPLAN_XML OFF`. Errors become `StatementFailed`.
  - `test_connection` returns `ok=False` with the message "Set the environment variable {dsn_env} to the SQL Server connection string." when the variable is missing. For any connect error it returns a redacted, one-sentence message.
- Produces (`adapters/registry.py`):
  - `build_adapter(conn: Connection, session_factory, user: str) -> TargetAdapter`
  - `kind == "snowflake"` → `NotImplementedError("Snowflake connections arrive in v2.")`
- `sqlserver_setup.sql` contains:
  - Database `ETL_STUDIO`; schemas `etl`, `scratch`, `fixture`.
  - Fixture tables: `fixture.customers(id INT PK, name NVARCHAR(100), region NVARCHAR(50))`, `fixture.orders(id INT PK, customer_id INT, amount DECIMAL(12,2), order_date DATE)` with ~20 rows (including 2 orphan `customer_id`s), and `fixture.[Order Lines](order_id INT, line_no INT, sku NVARCHAR(20))`.
  - Login and user `etl_studio_app` with: `db_datareader` on `ETL_STUDIO` and on each restored source DB (a placeholder comment for their names); `CREATE TABLE` on `ETL_STUDIO`; `ALTER`/`INSERT`/`DELETE`/`SELECT` on schemas `etl` and `scratch`; `SHOWPLAN`.

- [ ] **Step 1: Write failing unit tests (fake runner, no SQL Server)**

```python
def test_catalog_search_binds_query_and_covers_configured_dbs(fake_runner):
    adapter = SqlServerAdapter(CONFIG, fake_runner)   # source_databases=["SalesDemo"], target_database="ETL_STUDIO"
    adapter.catalog_search("ord")
    sqls = [c.sql for c in fake_runner.calls]
    assert any("[SalesDemo].INFORMATION_SCHEMA.TABLES" in s for s in sqls)
    assert any("[ETL_STUDIO].INFORMATION_SCHEMA.TABLES" in s for s in sqls)
    assert all("ord" not in s for s in sqls) and all(c.params == ("%ord%",) for c in fake_runner.calls)

def test_describe_rejects_unconfigured_database(fake_runner):
    with pytest.raises(ValueError, match="not configured"):
        SqlServerAdapter(CONFIG, fake_runner).describe(TableRef("Other", "dbo", "t"))

def test_connection_missing_env_var(monkeypatch, fake_runner):
    monkeypatch.delenv("ETL_SQLSERVER_DSN", raising=False)
    check = SqlServerAdapter.from_connection(conn_row(), session_factory, "u").test_connection()
    assert not check.ok and "ETL_SQLSERVER_DSN" in check.message

def test_connection_error_hides_secrets(monkeypatch):
    monkeypatch.setenv("ETL_SQLSERVER_DSN", "Server=x;UID=u;PWD=hunter2")
    monkeypatch.setattr("pyodbc.connect", raise_(Exception("Login failed. Server=x;UID=u;PWD=hunter2")))
    check = SqlServerAdapter.from_connection(conn_row(), session_factory, "u").test_connection()
    assert not check.ok and "hunter2" not in check.message

def test_config_rejects_connection_string_as_env_name():
    with pytest.raises(ValidationError): SqlServerConfig(dsn_env="Server=x;PWD=y", target_database="E", source_databases=[])

def test_registry_snowflake_not_yet():
    with pytest.raises(NotImplementedError, match="v2"): build_adapter(conn_row(kind="snowflake"), sf, "u")
```

- [ ] **Step 2:** Run `.venv/Scripts/python.exe -m pytest backend/tests/unit/adapters -q`. Expected: FAIL.
- [ ] **Step 3:** Implement `base.py`, `sqlserver.py`, `registry.py` and `sqlserver_setup.sql`.
- [ ] **Step 4:** Rerun the unit tests. Expected: PASS.
- [ ] **Step 5: Write the integration tests** (`@pytest.mark.sqlserver`; skip unless `ETL_SQLSERVER_DSN` is set; config `source_databases=["ETL_STUDIO"]`)

```python
def test_test_connection_ok(adapter): assert adapter.test_connection().ok
def test_catalog_search_finds_fixture_tables(adapter):
    names = {(t.schema, t.name) for t in adapter.catalog_search("order")}
    assert ("fixture", "orders") in names and ("fixture", "Order Lines") in names
def test_describe_table_with_space_in_name(adapter):
    info = adapter.describe(TableRef("ETL_STUDIO", "fixture", "Order Lines"))
    assert [c.name for c in info.columns] == ["order_id", "line_no", "sku"]
def test_sample_respects_n(adapter):
    assert len(adapter.sample(TableRef("ETL_STUDIO", "fixture", "orders"), n=5).rows) == 5
def test_explain_valid_and_invalid(adapter):
    adapter.explain("SELECT region, SUM(amount) FROM fixture.orders o JOIN fixture.customers c ON o.customer_id = c.id GROUP BY region")
    with pytest.raises(StatementFailed): adapter.explain("SELECT * FROM fixture.no_such_table")
def test_every_call_is_audited(adapter, audit_rows):
    adapter.sample(TableRef("ETL_STUDIO", "fixture", "orders"))
    assert audit_rows()[-1].outcome == "ok"
```

- [ ] **Step 6:** After Task 0, run `.venv/Scripts/python.exe -m pytest backend/tests/integration -m sqlserver -q`. Expected: PASS. If Task 0 isn't done yet, record "integration pending Task 0" in the commit body. Do not mark the tests as skipped-passing.
- [ ] **Step 7:** Commit: `feat(adapters): target adapter protocol and SQL Server adapter`.

---

### Task 7: LLM gateway and usage recording

**Files:**
- Create: `backend/src/etl_studio/llm/__init__.py`, `llm/gateway.py`, `llm/usage.py`
- Test: `backend/tests/unit/llm/test_gateway.py`, `backend/tests/unit/llm/test_usage.py`

**Interfaces:**
- Consumes: `Settings` (Task 2); `LlmUsage`, session factory (Task 3).
- Produces:
  - `ProviderName = Literal["azure_openai", "groq"]`
  - `@dataclass class ProviderInfo(name: ProviderName, label: str, configured: bool, missing: list[str])`. Labels: `"Azure OpenAI"`, `"Groq"`.
  - `list_providers(settings: Settings) -> list[ProviderInfo]`
  - `class ProviderNotConfigured(Exception)` with `missing: list[str]`. Message: `"Azure OpenAI isn't configured. Set ETL_AZURE_OPENAI_ENDPOINT, …"`.
  - `get_chat_model(provider: ProviderName, settings: Settings) -> BaseChatModel`:
    - `AzureChatOpenAI(azure_endpoint, api_key, api_version, azure_deployment, temperature=0, timeout=settings.llm_timeout_s, max_retries=settings.llm_max_retries)`
    - `ChatGroq(model=settings.groq_model, api_key, temperature=0, timeout, max_retries)`
  - `class UsageRecorder(BaseCallbackHandler)`: `__init__(self, session_factory, provider: ProviderName, model: str, stage: str, thread_id: str | None = None)`. `on_llm_end` sums `usage_metadata` (input/output tokens) across generations and inserts one `LlmUsage` row.
- **Required settings:**
  - Azure: `azure_openai_endpoint`, `azure_openai_api_key`, `azure_openai_api_version`, `azure_openai_deployment`.
  - Groq: `groq_api_key`, `groq_model`.

- [ ] **Step 1: Write failing tests**

```python
def test_list_providers_reports_missing(empty_settings):
    info = {p.name: p for p in list_providers(empty_settings)}
    assert not info["groq"].configured and "ETL_GROQ_API_KEY" in info["groq"].missing
    assert info["azure_openai"].label == "Azure OpenAI"

def test_get_chat_model_unconfigured_names_missing(empty_settings):
    with pytest.raises(ProviderNotConfigured) as e: get_chat_model("groq", empty_settings)
    assert "ETL_GROQ_MODEL" in str(e.value)

def test_get_chat_model_groq_applies_timeouts(groq_settings):
    m = get_chat_model("groq", groq_settings)
    assert isinstance(m, ChatGroq) and m.temperature == 0 and m.max_retries == 2

def test_get_chat_model_azure(azure_settings):
    assert isinstance(get_chat_model("azure_openai", azure_settings), AzureChatOpenAI)

def test_importing_gateway_creates_no_clients(monkeypatch):
    # patch ChatGroq/AzureChatOpenAI constructors to raise; importlib.reload(gateway) must not raise

def test_usage_recorder_writes_row(session_factory, audit_free_db):
    model = GenericFakeChatModel(messages=iter([AIMessage("hi", usage_metadata={"input_tokens": 7, "output_tokens": 3, "total_tokens": 10})]))
    model.invoke("x", config={"callbacks": [UsageRecorder(session_factory, "groq", "m", "requirements", "t1")]})
    row = one_llm_usage_row(session_factory)
    assert (row.input_tokens, row.output_tokens, row.stage, row.thread_id) == (7, 3, "requirements", "t1")
```

- [ ] **Step 2:** Run `.venv/Scripts/python.exe -m pytest backend/tests/unit/llm -q`. Expected: FAIL.
- [ ] **Step 3:** Implement `gateway.py` and `usage.py`.
- [ ] **Step 4:** Rerun. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(llm): provider gateway for Azure OpenAI and Groq, usage recording`.

---

### Task 8: FastAPI service — health, providers, connections

**Files:**
- Create: `backend/src/etl_studio/api/__init__.py`, `api/app.py`, `api/deps.py`, `api/routes/health.py`, `api/routes/llm.py`, `api/routes/connections.py`, `api/schemas.py`
- Test: `backend/tests/unit/api/test_api.py`

**Interfaces:**
- Consumes: Settings / logging (Task 2), DB (Task 3), `build_adapter` / `SqlServerConfig` (Task 6), `list_providers` (Task 7).
- Produces:
  - `create_app(settings: Settings | None = None) -> FastAPI`. On startup it configures logging and runs migrations to head.
  - Dependencies: `get_session`, and `acting_user` (header `X-Acting-User`, defaulting to `settings.acting_user`).
  - `GET /health` → `{"status": "ok"}`
  - `GET /llm/providers` → `[{"name", "label", "configured", "missing"}]`
  - `GET /connections`, `POST /connections` (`ConnectionIn{name, kind: Literal["sqlserver"], config: SqlServerConfig, send_sample_rows: bool = True}`) → 201 `ConnectionOut{id, name, kind, config, send_sample_rows, created_by, created_at}`
  - `PATCH /connections/{id}` (partial `ConnectionPatch`)
  - `POST /connections/{id}/test` → `{"ok", "message", "server_version"}`
  - Unknown id → 404 `{"detail": "Connection not found."}`. Duplicate name → 409 `{"detail": "A connection with this name already exists."}`.
  - A `dsn_env` that looks like a connection string → 422 with "Enter the name of an environment variable, not the connection string itself."
- Run locally: `.venv/Scripts/python.exe -m uvicorn etl_studio.api.app:create_app --factory --reload`

- [ ] **Step 1: Write failing tests** (TestClient; `app_db_url` pointing at `tmp_path`)

```python
def test_health(client): assert client.get("/health").json() == {"status": "ok"}

def test_providers_endpoint_lists_missing(client):
    body = {p["name"]: p for p in client.get("/llm/providers").json()}
    assert body["groq"]["configured"] is False and "ETL_GROQ_API_KEY" in body["groq"]["missing"]

def test_create_and_list_connection_records_acting_user(client):
    r = client.post("/connections", json=VALID, headers={"X-Acting-User": "shubham"})
    assert r.status_code == 201 and r.json()["created_by"] == "shubham"
    assert [c["name"] for c in client.get("/connections").json()] == [VALID["name"]]

def test_duplicate_connection_name_409(client): ...
def test_dsn_value_instead_of_env_name_422(client):
    bad = {**VALID, "config": {**VALID["config"], "dsn_env": "Server=x;PWD=y"}}
    r = client.post("/connections", json=bad)
    assert r.status_code == 422 and "environment variable" in r.text and "PWD=y" not in r.text

def test_patch_toggles_sample_rows(client): ...
def test_unknown_connection_404(client): assert client.post("/connections/nope/test").status_code == 404

def test_connection_test_endpoint_hides_secrets(client, monkeypatch):
    monkeypatch.setenv("ETL_SQLSERVER_DSN", "Server=x;UID=u;PWD=hunter2")
    monkeypatch.setattr("pyodbc.connect", raise_(Exception("Login failed. Server=x;PWD=hunter2")))
    cid = client.post("/connections", json=VALID).json()["id"]
    body = client.post(f"/connections/{cid}/test").json()
    assert body["ok"] is False and "hunter2" not in json.dumps(body)
```

- [ ] **Step 2:** Run `.venv/Scripts/python.exe -m pytest backend/tests/unit/api -q`. Expected: FAIL.
- [ ] **Step 3:** Implement the routes, schemas and deps.
- [ ] **Step 4:** Rerun. Expected: PASS. Then start uvicorn and check that `curl http://127.0.0.1:8000/health` returns `{"status":"ok"}`.
- [ ] **Step 5:** Commit: `feat(api): health, LLM providers and connections endpoints`.

---

### Task 9: Parquet export dev script

**Files:**
- Create: `backend/scripts/export_to_parquet.py`
- Test: `backend/tests/unit/scripts/test_export_to_parquet.py`

**Interfaces:**
- Consumes: `quote_ident` (Task 4).
- Produces:
  - `export_table(conn: DbApiConnection, select_sql: str, out_path: Path, batch_size: int = 50_000) -> int`. Streams with `fetchmany`, writes with `pyarrow.parquet.ParquetWriter`, and returns the row count.
  - `main(argv: list[str] | None = None) -> int`. CLI flags:
    - `--dsn-env` (default `ETL_SQLSERVER_DSN`), `--database`, `--schema`, `--tables` (comma-separated; default: all base tables in the schema), `--out-dir`, `--batch-size`
    - Writes `<out-dir>/<schema>.<table>.parquet` and prints one line per table: `"<schema>.<table>: <n> rows"`.
  - Read-only: no audit (dev tooling, not the app).

- [ ] **Step 1: Write failing tests** (sqlite3 source)

```python
def test_export_table_roundtrip(tmp_path):
    conn = sqlite3.connect(":memory:"); conn.execute("CREATE TABLE t (id INTEGER, name TEXT)")
    conn.executemany("INSERT INTO t VALUES (?, ?)", [(i, f"n{i}") for i in range(7)])
    n = export_table(conn, "SELECT id, name FROM t", tmp_path / "t.parquet", batch_size=3)
    table = pq.read_table(tmp_path / "t.parquet")
    assert n == 7 and table.num_rows == 7 and table.column_names == ["id", "name"]

def test_export_empty_table_writes_schema_only(tmp_path): ...  # 0 rows, file exists, columns preserved
def test_main_requires_out_dir(capsys): assert main(["--database", "X", "--schema", "dbo"]) == 2
```

- [ ] **Step 2:** Run `.venv/Scripts/python.exe -m pytest backend/tests/unit/scripts -q`. Expected: FAIL.
- [ ] **Step 3:** Implement. Infer the Arrow schema from the first batch; for an empty result, use `pa.string()` per column from `cursor.description`.
- [ ] **Step 4:** Rerun. Expected: PASS. After Task 0, run it against the restored demo DB and check that Parquet files appear in the out dir.
- [ ] **Step 5:** Commit: `feat(scripts): export SQL Server tables to Parquet for local ingestion`.

---

## Phase 1 exit check

- [ ] `.venv/Scripts/python.exe -m pytest -q` → all unit tests pass.
- [ ] `.venv/Scripts/python.exe -m ruff check backend && .venv/Scripts/python.exe -m ruff format --check backend && .venv/Scripts/python.exe -m mypy backend/src` → clean.
- [ ] After Task 0: `.venv/Scripts/python.exe -m pytest -m sqlserver -q` → pass.

**Next plans:** Phase 2 (build lifecycle on LangGraph with gates, plus SSE and a minimal UI), Phase 3 (Daylight UI), Phase 4 (operations), Phase 5 (Q&A, lineage, hardening). Each gets its own plan once the previous phase has merged.
