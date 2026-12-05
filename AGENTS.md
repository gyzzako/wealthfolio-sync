# AGENTS.md — Wealthfolio Sync

Self-hosted Go service: syncs transactions from OKX, Coinbase, and Trade Republic
into a local SQLite database, then exports one CSV per source — matching each
Wealthfolio account — for Wealthfolio.

The authoritative spec is **`INSTRUCTIONS.md`** (37 sections, loaded automatically
as an instruction file). Read the relevant sections before changing a component.
Do not claim a feature is implemented unless it is actually in the code — several
spec sections are still deferred (see "Known gaps" below).

## Reference docs & skills

- **OKX V5 API** — self-contained skill at `.agents/skills/okx-v5-api/` (MIT, generated 2026-11-03, v0.4.0, ~18 MB, 1,996 files). **Use it instead of guessing OKX endpoints**: `SKILL.md` is the router, `sites.json` maps site -> REST/WS base URL, `index/` locates the endpoint doc, `docs/` holds the per-endpoint bodies. Prefer the `okex` (Global) docs for this project — the `us`/`my`/`turkey` variants are bundled but not needed here. Focused copies of the six endpoints this connector uses live in `docs/api/okx/`. Do not edit the skill files by hand; it is generated content — re-fetch the skill from the upstream mirror if OKX docs move.
- **Coinbase Exchange API** — reference index at `docs/api/coinbase/exchange-api-ref.txt` (accounts, ledger entries, transfers). No full docs mirror is bundled; check the official Coinbase Exchange API docs if the index is insufficient.

## Commands

- Build: `go build ./...`
- Vet: `go vet ./...`
- Test: `go test ./...` (all tests are mocked/offline — no network, no real API keys)
- Format: `gofmt -w <file>`
- Run: needs `DATA_DIR` (see `.env.example`); e.g.
  `DATA_DIR=./data go run ./cmd/wealthfolio-sync -listen :8080`

Before claiming work is complete, run `go vet ./...`, `go build ./...`, and
`go test ./...` and report the results. Do not commit "done" without evidence.

## Architecture

Pipeline: **Source → Normalize → Persist → Deduplicate → Export**.

- `cmd/wealthfolio-sync/main.go` — entrypoint: loads config → opens DB → migrates →
  builds connectors from config → starts scheduler (background) → serves HTTP with
  SIGINT/SIGTERM graceful shutdown.
- `internal/config` — env-var config (`.env` is gitignored; never log values).
- `internal/models` — transaction model; `decimal.Decimal` for all financial values;
  UTC timestamps stored as int64 **milliseconds**.
- `internal/database` — schema migrations (`database.go`) + versioned once-only
  migration registry (`migrations.go`), `InsertTransaction`
  (`INSERT OR IGNORE` → `(inserted bool, err error)`), sync-state get/upsert,
  export helpers (`exporter.go`), import-file dedup.
- `internal/connectors` — `Connector` interface (`Name()`, `Sync(ctx, state) (SyncResult, error)`).
  Connectors do auth, retrieval, pagination, rate-limiting, retry, and parse/normalize
  **only** — no Wealthfolio logic.
  - `okx/` — spot fills, deposits, withdrawals, fees/bills.
  - `coinbase/` — accounts, ledger entries, transfers.
  - `traderepublic/` — file-based importer (CSV). Never calls an
    unofficial API. Never trades, withdraws, or moves funds.
  - `httpx/` — shared rate-limit/retry HTTP helper (per-endpoint `MinInterval`,
    bounded backoff, honors `Retry-After`).
- `internal/scheduler` — `robfig/cron/v3`, `@every <SYNC_INTERVAL>`,
  `SkipIfStillRunning`; per-connector independence (one failure does not stop
  the others); the exporter runs once per cycle after all connectors.
- `internal/exporters/wealthfolio` — CSV export (UTF-8, ISO-8601 dates); writes
  one `wealthfolio_import_<source>_<unix>.csv` per source into
  `wealthfolio-exports/`, with per-source failure isolation (a failing source
  leaves its rows FAILED without aborting the others).
- `internal/api` — HTTP: `/health`, `/ready`, `/status`; `/sync` triggers a manual sync (202 / 409).

## Conventions

- Go 1.21+; `log/slog` for logging; `context.Context` threaded through I/O;
  `shopspring/decimal` for money; `database/sql` with explicit migrations (no ORM).
- **Never log credentials or secrets** (`OKX_API_KEY/SECRET/PASSPHRASE`,
  `COINBASE_API_KEY/SECRET/PASSPHRASE`, `WEALTHFOLIO_API_TOKEN`). `.env` is
  gitignored — never print it.
- Financial values are `decimal.Decimal`. Timestamps are int64 epoch **milliseconds**,
  UTC. Preserve the source's original timestamp in the transaction.
- Deduplication: UNIQUE(source, account, external_id) with `INSERT OR IGNORE`.
  Do not bypass it; do not generate random IDs (use the deterministic
  identity/fingerprint from the spec §15). Trade Republic files are deduped by sha256.
- Connectors must be individually failure-isolated (one connector failing must not
  abort the others) and must persist per-source sync state.
- Tests: mocked HTTP via `httptest` (or temp files for trade-republic); no network,
  no real keys, no sleeps beyond retry/backoff times. Keep them green.
- Tests and fixture data are always **synthetic** — invented values, never real
  transactions, balances, ids, or timestamps. Real data lives only in gitignored
  files (`data/`, `archive-`*, `.smoke-data/`) and must never be committed.
- Do not invent endpoints or fields. Unverifiable parts go behind interfaces with
  documented limitations.

## Known gaps (do NOT claim these are done)

- Live smoke test against OKX/Coinbase — blocked (no API keys); connectors are
  verified against mocked HTTP only.

## Environment

- Credentials: `.env` (gitignored, never printed) or process env; template in `.env.example`.
- Git: local repo on `main` with remote `origin` = `https://github.com/gyzzako/wealthfolio-sync.git`. Nothing is pushed without an explicit go-ahead.
- Windows 10 host; the `bash` tool (`git`, `sed`, `grep`, etc.) is available and preferred over PowerShell `-replace`-style edits — use the editor tools for file changes.
- Data hygiene: `.env`, `*.db`, `data/`, `.smoke-data/`, `archive-2026-Q3.csv`, `wealthfolio-exports/`, and Trade Republic imports are all gitignored. The tracked API reference docs (`.agents/skills/okx-v5-api/`, `docs/api/`) are generated/reference material — never account data.
