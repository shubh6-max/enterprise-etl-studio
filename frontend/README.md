# ETL Studio frontend

Vite + React + TypeScript, MathCo "Daylight" visual direction (spec §7).

## Run

From the repo root:

```bash
npm --prefix frontend install
npm --prefix frontend run dev        # real backend: start it first (see CLAUDE.md), app on http://localhost:5173
npm --prefix frontend run dev:mock   # simulated build conversation; Data sources still uses the real backend
```

## Brand assets (not committed)

The Graphik web-font licence is an open item (spec §10), so brand files stay out of git. Copy these into
`frontend/public/brand/` from the MathCo brand kit (or the local brainstorm folder
`.superpowers/brainstorm/877-1796198498/content/`):

- `Graphik-Light.otf`, `Graphik-Regular.otf`, `Graphik-Medium.otf`
- `GraphikCompact-Light.otf`, `GraphikCompact-Regular.otf`, `GraphikCompact-Medium.otf`
- `New_Gradient-02.jpg`
- `rgb_peach_symbol.svg`

Without them the app falls back to system fonts, a CSS gradient and the logo's alt text.

## Checks

```bash
npm --prefix frontend run typecheck
npm --prefix frontend run lint
npm --prefix frontend run test
npm --prefix frontend run e2e        # first time: npx --prefix frontend playwright install chromium
```
