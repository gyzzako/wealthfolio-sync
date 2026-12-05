# Wealthfolio Sync

Self-hosted service that aggregates transactions from OKX, Coinbase, and Trade
Republic into a local SQLite database, then exports them — one CSV per source,
matching each Wealthfolio account — for [Wealthfolio](https://wealthfolio.com/).

## What it does today

- **OKX** — read-only connector against the official OKX REST API
  (`openapi.okx.com`): spot fills, deposits, withdrawals, bills/fees.
- **Coinbase Exchange** — read-only connector against the official Exchange REST
  API (`api.exchange.coinbase.com`): ledger entries (buys/sells, fees, transfers/
  conversions) and transfers (deposits/withdrawals).
- **Trade Republic** — file-based importer for CSV exports dropped into a
  directory. Never calls an unofficial API. Each row must carry a
  `transaction_id`; rows missing it are recorded as errors and skipped.
  Deduplication is two-level: files are tracked by sha256, and
  transactions are unique on `(source, account, external_id)`.
- **Wealthfolio** — CSV exporter. Wealthfolio does not publish a documented
  REST import API for self-hosted instances, so exports are written as UTF-8
  CSVs — one per source ('wealthfolio_import_<source>_<ts>.csv') in
  `wealthfolio-exports/`, each meant for its matching Wealthfolio account,
  and imported via the Wealthfolio web UI.

Pipeline: Source → Normalize → Persist → Deduplicate → Export.

```mermaid
flowchart TD
    subgraph Connectors
        O[OKX] --> N[Normalizer]
        C[Coinbase] --> N
        TR[Trade Republic CSV] --> N
    end
    N --> S[SQLite]
    S --> E[Wealthfolio CSV exporter]
```

## Repository

Git on branch `main` (remote `origin`: https://github.com/gyzzako/wealthfolio-sync.git).
API reference docs live alongside the code: full OKX V5 skill at
`.agents/skills/okx-v5-api/` (generated, ~19 MB, do not edit by hand), focused OKX
endpoint docs at `docs/api/okx/`, Coinbase Exchange API index at
`docs/api/coinbase/exchange-api-ref.txt` (the CDP/payments index is not used).

## Requirements

- Go 1.20+
- SQLite via `modernc.org/sqlite` (pure Go, no CGO)
- Docker (optional)

## Quickstart

```bash
cp .env.example .env    # fill in real values; never commit .env
go build ./...
DATA_DIR=./data go run ./cmd/wealthfolio-sync -listen :8080
```

Or with Docker:

Copy `.env.example` to `.env` and fill in real values, then:

```bash
docker compose up -d
```

The service listens on the `LISTEN_ADDR` value by default (`:8080`), or on
the address passed to the `-listen` flag (which wins when set).

## Configuration

See `.env.example` for all environment variables (listen address, database
path, sync interval, connector toggles, credentials, export directory, dry
run). Only credentials for the connectors you enable are required.

## Dry run

Set `DRY_RUN=true` to run the full pipeline without writing anything: the
connectors retrieve, parse, and normalize data, check duplicates against
existing records (read-only), and report how many transactions would be
imported. No transactions are inserted, no files are marked processed, no
sync state or sync runs are recorded, and the Wealthfolio export is skipped.
The log line reports the per-type breakdown of would-be-imported
transactions (e.g. `by_type=BUY=12 FEE=5 SELL=8`). Run `DRY_RUN=false` for
real syncs.

## HTTP API

- `GET /health` — liveness
- `GET /ready` — database ping
- `GET /status` — last sync per source (timestamp + error), latest sync run
  per source, transaction/export/import-file counts
- `GET /metrics` — Prometheus text exposition of the status data: per-source
  sync state, last-run duration/success, transaction/export/import-file
  gauges (no auth, same reachability as `/status`)
- `POST /sync` — triggers a background sync (202 Accepted; 409 if one is
  already in progress; 405 for non-POST). When `SYNC_API_TOKEN` is set, the
  request must carry `Authorization: Bearer <token>` (401 otherwise). Leave
  the token empty to keep `/sync` open.

## Development

```bash
go vet ./...
go test ./...
go build ./...
```

All tests are mocked/offline — no network, no real API keys, and no real
transaction data: fixtures are invented synthetic data.

## Security

- Use read-only exchange API keys: no trading, withdrawal, transfer, or
  withdrawal permissions.
- Credentials come from the environment only and are never logged. `.env` is
  gitignored; so are the SQLite database, Trade Republic imports, and export
  CSVs.
- External calls use HTTPS.
- Only synthetic (invented) data appears in tests and fixtures. Real data
  (database, imports, exports, archives) is gitignored and never committed.
- Wealthfolio needs only read/import access.

## Known limitations

- Wealthfolio integration is CSV export only — there is no REST import API used.
  Export writes one UTF-8 CSV per source (`wealthfolio_import_<source>_<unix>.csv`),
  each meant for the matching Wealthfolio account, tracked per transaction
  (`PENDING → EXPORTING → EXPORTED | FAILED`, `exports` table) with retries and a
  restart-safe flow. A failing source leaves its rows FAILED and does not abort the
  other sources' exports.
- HTTP `/sync` has no authentication — do not expose it beyond trusted networks.
- Trade Republic import is CSV-only.
- No live smoke test has been run against the OKX or Coinbase APIs — both
  connectors are verified against mocked HTTP responses.
- Trade Republic tests build temp files, with synthetic fixture files checked in
  under `tests/fixtures/traderepublic/` (see that directory's README — the files
  are invented, not official Trade Republic exports).
