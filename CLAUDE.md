# Enterprise ETL Studio

## Python environment
- Shared venv: `.venv/` at repo root, Python 3.12 (created with `uv venv .venv --python 3.12`).
- Always run Python via `.venv/Scripts/python.exe` (Windows). Never use the system Python (3.14).
- Install packages with `uv pip install ...` (uv auto-detects `.venv`). Record every dependency in `backend/pyproject.toml`; don't install ad hoc.

## Code navigation
- `.codegraph/` index exists: use `codegraph_explore` (MCP) or `codegraph explore "<query>"` before grep/reading files.

## Status
- Complete revamp in progress. Design: `docs/superpowers/specs/2026-12-02-etl-studio-revamp-design.md` (source of truth). Legacy audit: `docs/audit/2026-12-02-legacy-audit.md`.
- v1 = local SQL Server target only; Snowflake is v2 (keep the adapter interface Snowflake-ready).
- LLM: Azure OpenAI or Groq, chosen per conversation in the UI. No silent fallback.
- Frontend: Vite + React + TS, MathCo "Daylight" visual direction.
- No write to a target schema or schedule without a recorded approval for that version's content hash.
- Legacy code (`legacy/`: `agents/`, `core/`, `utils/`, `llm/`, `run.py`) is reference only.

## Commands
Run everything from the repo root, always passing a path (pytest and ruff discover `backend/pyproject.toml`; mypy needs `--config-file`).
- Install: `uv pip install -e "backend[dev]"`
- Unit tests: `.venv/Scripts/python.exe -m pytest backend/tests -q` (excludes `sqlserver`-marked tests)
- Single file: `.venv/Scripts/python.exe -m pytest backend/tests/unit/test_smoke.py -q`
- SQL Server integration tests (need local SQL Server, `ETL_SQLSERVER_DSN`): `.venv/Scripts/python.exe -m pytest backend/tests -m sqlserver -q`
- Lint: `.venv/Scripts/python.exe -m ruff check backend` and `.venv/Scripts/python.exe -m ruff format --check backend`
- Types: `.venv/Scripts/python.exe -m mypy --config-file backend/pyproject.toml backend/src`
- API server: `.venv/Scripts/python.exe -m uvicorn etl_studio.api.app:create_app --factory --reload`

## Frontend (`frontend/`, Node 24, npm; exact versions via `frontend/.npmrc`)
Run from the repo root with `npm --prefix frontend run <script>`:
- `dev` (proxies `/api` → backend on :8000), `dev:mock` (simulated build conversation, `VITE_MOCK_BUILD=1`)
- `test` (Vitest), `typecheck` (`tsc -b`), `lint` (oxlint), `e2e` (Playwright), `build`
- Brand fonts/gradient/logo go in git-ignored `frontend/public/brand/` (Graphik licence pending); see `frontend/README.md`.
- Colours only from `frontend/src/styles/theme.css` tokens; `src/test/brand-guard.test.ts` enforces it.
