# Enterprise ETL Studio

## Python environment
- Shared venv: `.venv/` at repo root, Python 3.12 (created with `uv venv .venv --python 3.12`).
- Always run Python via `.venv/Scripts/python.exe` (Windows). Never use the system Python (3.14).
- Install packages with `uv pip install ...` (uv auto-detects `.venv`). Record every dependency in the requirements file; don't install ad hoc.

## Code navigation
- `.codegraph/` index exists: use `codegraph_explore` (MCP) or `codegraph explore "<query>"` before grep/reading files.

## Status
- Complete revamp in progress. Design: `docs/superpowers/specs/2026-12-02-etl-studio-revamp-design.md` (source of truth). Legacy audit: `docs/audit/2026-12-02-legacy-audit.md`.
- v1 = local SQL Server target only; Snowflake is v2 (keep the adapter interface Snowflake-ready).
- LLM: Azure OpenAI or Groq, chosen per conversation in the UI. No silent fallback.
- Frontend: Vite + React + TS, MathCo "Daylight" visual direction.
- No write to a target schema or schedule without a recorded approval for that version's content hash.
- Legacy code (`agents/`, `core/`, `utils/`, `llm/`, `run.py`) is reference only.
