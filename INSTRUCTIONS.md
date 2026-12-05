# Build: Self-hosted Go Portfolio Sync → Wealthfolio

Build a production-quality, open-source, self-hosted Go application that aggregates personal investment/crypto transactions from:

- OKX
- Coinbase
- Trade Republic exports

and imports the normalized transactions into a self-hosted Wealthfolio instance.

The application must be designed around **correctness, idempotency, recoverability, and extensibility**.

This is a READ-ONLY synchronization service.

It must never place trades, withdraw funds, or modify assets on OKX or Coinbase.

---

# 1. High-level goal

Build this pipeline:

```text
                         ┌─────────────┐
                         │    OKX API  │
                         └──────┬──────┘
                                │
                                ▼
                         ┌─────────────┐
                         │ OKX Adapter │
                         └──────┬──────┘
                                │
                                │
┌─────────────────┐      ┌──────▼──────┐
│ Coinbase API    │─────►│ Normalizer  │
└─────────────────┘      └──────┬──────┘
                                │
┌─────────────────┐             │
│ Trade Republic  │─────────────┘
│ CSV export │
└─────────────────┘
                                │
                                ▼
                         ┌─────────────┐
                         │   SQLite    │
                         │             │
                         │ Transactions│
                         │ Sync state  │
                         │ Raw data    │
                         └──────┬──────┘
                                │
                                ▼
                         ┌─────────────┐
                         │ Wealthfolio │
                         │  Exporter   │
                         └─────────────┘
```

The core principle is:

**Never sync directly from an exchange into Wealthfolio.**

Always:

```text
Source → Normalize → Persist → Deduplicate → Export
```

SQLite is the application's source of truth.

---

# 2. Important instructions for the agent

Do NOT blindly assume that APIs or endpoints exist.

Before implementing external integrations:

1. Inspect the current official API documentation if internet access is available.
2. Inspect the actual Wealthfolio source/API/OpenAPI specification if available.
3. Verify request formats, authentication, pagination, response fields, and transaction semantics.
4. Do not invent endpoints.
5. Do not invent transaction fields.
6. If something cannot be verified, isolate it behind an interface and document the limitation.

The implementation must reflect the APIs that actually exist today.

---

# 3. Technology

Use:

- Go
- Go modules
- SQLite
- Docker
- Docker Compose
- `database/sql`
- Go `log/slog`
- `context.Context`
- `shopspring/decimal`
- `robfig/cron`

Prefer the Go standard library whenever practical.

Do NOT use an ORM unless there is a strong technical reason.

Use explicit SQL migrations.

Use dependency injection.

Keep packages small and focused.

---

# 4. Project structure

Use an idiomatic structure along these lines:

```text
portfolio-sync/
│
├── cmd/
│   └── portfolio-sync/
│       └── main.go
│
├── internal/
│   ├── config/
│   ├── database/
│   ├── models/
│   ├── sync/
│   ├── scheduler/
│   │
│   ├── connectors/
│   │   ├── okx/
│   │   ├── coinbase/
│   │   └── traderepublic/
│   │
│   ├── exporters/
│   │   └── wealthfolio/
│   │
│   └── api/
│
├── migrations/
│
├── tests/
│   └── fixtures/
│       └── traderepublic/
│
├── docs/
│
├── data/
│
├── Dockerfile
├── docker-compose.yml
├── .env.example
├── .gitignore
├── go.mod
└── README.md
```

You may improve this structure where appropriate, but preserve clear separation between:

- source connectors
- normalization
- persistence
- deduplication
- exporters
- scheduling
- HTTP API

---

# 5. Common transaction model

Create a common normalized transaction model.

It must support at least:

```text
BUY
SELL
DEPOSIT
WITHDRAWAL
TRANSFER
FEE
INTEREST
DIVIDEND
REWARD
TAX
OTHER
```

The model should contain fields similar to:

```text
ID
Source
Account
ExternalID
Type

Asset
Quantity

QuoteCurrency
Price
Amount
AmountCurrency

Fee
FeeCurrency

Timestamp

Metadata
RawPayload

CreatedAt
UpdatedAt
```

Use `decimal.Decimal` for all financial values.

Never use `float64` for monetary quantities.

All internal timestamps should be UTC.

Preserve the original source timestamp.

---

# 6. Connector interface

Create a clean connector interface.

For example:

```go
type Connector interface {
    Name() string
    Sync(ctx context.Context, state SyncState) (SyncResult, error)
}
```

Adapt this if a better design is appropriate.

Each connector is responsible only for:

- authentication
- retrieving source data
- pagination
- rate limiting
- retryable errors
- source-specific parsing
- conversion into the normalized model

Connectors must NOT contain Wealthfolio logic.

---

# 7. OKX connector

Implement an OKX connector using the current official OKX REST API.

Support the account/activity data required to reconstruct, where available:

- spot buys
- spot sells
- deposits
- withdrawals
- fees
- transfers
- other relevant account movements

Use the correct OKX endpoints.

Implement:

- authentication/signing
- pagination
- timestamp handling
- rate-limit handling
- transient retry
- API error handling

Use read-only API permissions.

Credentials:

```text
OKX_API_KEY
OKX_API_SECRET
OKX_API_PASSPHRASE
```

Never log credentials.

Create mocked HTTP tests for the OKX API.

Test:

- signing
- successful response
- pagination
- malformed response
- authentication failure
- rate limiting
- normalization
- duplicate handling

---

# 8. Coinbase connector

Implement Coinbase account transaction synchronization using the current official Coinbase API.

Support, where available:

- buys
- sells
- fills
- deposits
- withdrawals
- fees
- transfers
- other relevant account activity

Do not use market-data APIs as a substitute for account activity.

Handle:

- authentication
- pagination
- timestamps
- API errors
- rate limiting
- transient failures

Configuration should support the current Coinbase authentication mechanism.

Credentials must never appear in logs.

Write mocked API tests.

---

# 9. Trade Republic connector

Trade Republic is different.

Do NOT depend on an unofficial Trade Republic API.

Implement Trade Republic as a **file-based importer**.

The application should monitor a configurable directory:

```text
TRADE_REPUBLIC_IMPORT_DIR=/data/import/traderepublic
```

The intended workflow:

```text
Trade Republic
      │
      │ export
      ▼
CSV file
      │
      ▼
import directory
      │
      ▼
Trade Republic connector
      │
      ▼
parser
      │
      ▼
normalized transactions
```

---

# 10. Trade Republic formats

Support CSV files.

If the exact current Trade Republic export format cannot be verified, do not invent column names.

Instead:

- create a parser abstraction
- document the expected format
- include clearly marked synthetic test fixtures
- make the column mapping easy to adapt

If a real sample export is required for exact implementation, clearly identify that limitation.

---

# 11. Trade Republic parsing

The parser should be designed to handle:

- UTF-8
- comma-separated CSV
- semicolon-separated CSV
- quoted fields
- localized dates
- localized decimal separators
- currencies
- negative amounts
- positive amounts

Potential transaction types include:

```text
BUY
SELL
DIVIDEND
INTEREST
DEPOSIT
WITHDRAWAL
FEE
TAX
TRANSFER
```

The exact mapping must be based on the actual export format.

Do not silently guess transaction semantics.

If a row cannot be confidently parsed:

1. Preserve the original row.
2. Record an import error.
3. Log a warning.
4. Continue processing valid rows.

One malformed row must not prevent the rest of the file from importing.

---

# 12. Trade Republic file deduplication

This is extremely important.

Users may repeatedly export their entire Trade Republic history.

For example:

```text
January.csv
February.csv
FullHistory.csv
```

may contain overlapping transactions.

The same transaction must only exist once in the database.

Prefer a broker-provided transaction/reference ID if available.

Otherwise create a deterministic fingerprint using the strongest available fields, potentially including:

```text
account
date/time
transaction type
ISIN
security identifier
symbol
quantity
amount
currency
description/reference
```

Document the exact fingerprint algorithm.

Two identical transactions at the same timestamp must not accidentally collapse unless the source data indicates they are actually the same transaction.

---

# 13. Track imported files

Create an `import_files` table.

Example:

```text
id
source
path
filename
sha256
size
modified_at
processed_at
status
rows_total
rows_imported
rows_duplicate
rows_failed
error
```

Before processing a Trade Republic file:

1. Calculate SHA-256.
2. Check whether that hash has already been processed.
3. If yes, skip it safely.
4. If not, parse it.
5. Store the transactions.
6. Record the result.

Renaming a file must not cause it to be imported again.

Copying the same file to another directory must not cause duplicate transactions.

---

# 14. Database

Use SQLite.

Create migrations for at least:

```text
transactions
sync_states
sync_runs
exports
import_files
```

Optionally:

```text
raw_transactions
accounts
```

Store raw source information where useful.

Add database-level UNIQUE constraints for transaction identity.

The database must remain valid across application restarts.

---

# 15. Transaction identity

Design a strong identity system.

Prefer:

```text
source + account + external_id
```

when the source provides a reliable external ID.

Otherwise:

```text
source + account + deterministic fingerprint
```

Use a cryptographic hash for fingerprints.

Do not use random IDs for deduplication.

Do not rely only on timestamps or amounts.

The database itself must reject duplicate identities.

---

# 16. Sync state

Persist state for every source.

For APIs:

```text
last_successful_sync
last_transaction_timestamp
cursor
connector_state
last_error
```

For Trade Republic:

```text
last_scan
processed_files
file hashes
```

Use overlap windows when necessary.

For example, re-fetching the last few minutes/hours is acceptable if database deduplication makes it safe.

Never sacrifice data completeness merely to avoid duplicate API calls.

---

# 17. Wealthfolio integration

Wealthfolio is the destination.

Before implementing this part:

**inspect the current Wealthfolio implementation and determine the actual supported import mechanism.**

Possible options:

1. API
2. documented activity endpoint
3. CSV import
4. another supported mechanism

Prefer a programmatic API if available.

Do not invent:

```text
/api/v1/activities
```

or any other endpoint without verifying it.

Create:

```text
internal/exporters/wealthfolio/
```

with a dedicated client.

The exporter should receive only normalized transactions.

---

# 18. Wealthfolio idempotency

The Wealthfolio exporter must be safe.

Track export state locally:

```text
exports
-------
transaction_id
destination
destination_id
status
attempts
last_attempt
exported_at
error
```

Possible states:

```text
PENDING
EXPORTING
EXPORTED
FAILED
```

If Wealthfolio returns an identifier, store it.

If Wealthfolio supports idempotency keys, use them.

A failed request must never be marked as successful.

A process restart must not cause duplicate imports.

---

# 19. Export workflow

The complete workflow should be:

```text
SOURCE
  ↓
FETCH/READ
  ↓
NORMALIZE
  ↓
DATABASE
  ↓
DEDUPLICATE
  ↓
PENDING_EXPORT
  ↓
WEALTHFOLIO
  ↓
EXPORTED
```

If Wealthfolio is unavailable:

```text
PENDING_EXPORT
       ↓
FAILED
       ↓
retry
```

The original transaction remains safely stored.

---

# 20. Scheduler

Support:

```text
SYNC_INTERVAL=10m
```

At startup:

1. Validate configuration.
2. Run migrations.
3. Load sync state.
4. Perform initial synchronization.
5. Start scheduler.

Each source should be independent.

If OKX fails:

```text
OKX failure
    ↓
Coinbase still runs
    ↓
Trade Republic still runs
```

Do not allow one connector failure to stop the entire service.

Do not allow overlapping executions of the same connector.

---

# 21. Trade Republic scheduling

During every sync cycle:

```text
scan TRADE_REPUBLIC_IMPORT_DIR
```

Find:

```text
*.csv
```

Process new files.

A simple periodic scan is preferred over a filesystem watcher because it is predictable in Docker.

---

# 22. CLI

Provide commands similar to:

```bash
portfolio-sync sync

portfolio-sync sync --source okx

portfolio-sync sync --source coinbase

portfolio-sync sync --source traderepublic

portfolio-sync import traderepublic /path/to/file.csv

portfolio-sync status
```

Also support:

```bash
portfolio-sync version
```

Use Go's standard CLI tooling unless a framework is justified.

---

# 23. Dry run

Implement:

```bash
portfolio-sync sync --dry-run
```

and/or:

```text
DRY_RUN=true
```

Dry run should:

- retrieve/read data
- parse
- normalize
- check duplicates
- report results
- NOT export to Wealthfolio

For Trade Republic, dry run must NOT mark the file as processed.

Example:

```text
Trade Republic

File: history.csv

Rows:
  1523

New:
  37

Duplicates:
  1480

Errors:
  6

Would import:
  BUY        12
  SELL        8
  DIVIDEND   10
  INTEREST    2
  FEE         5
```

---

# 24. HTTP API

Expose:

```text
GET  /health
GET  /ready
GET  /status
GET  /metrics
POST /sync
```

`POST /sync` triggers a manual synchronization.

`GET /metrics` exposes the service's gauges in the Prometheus text exposition
format (`text/plain; version=0.0.4`): per-source sync state, last-run
duration/success, and transaction, export and import-file counts — the same
data `/status` exposes, without secrets.

`/status` should expose:

```text
last OKX sync
last Coinbase sync
last Trade Republic scan
last Wealthfolio export
transaction counts
duplicate counts
failed exports
import errors
last error
```

Never expose secrets.

If necessary, protect `/sync` with configurable authentication.

---

# 25. Logging

Use structured `log/slog`.

Examples:

```text
INFO sync_started source=okx
INFO transactions_fetched source=okx count=124
INFO transactions_new source=okx count=12
INFO transactions_duplicate source=okx count=112

INFO file_detected source=traderepublic file=history.csv
INFO file_parsed source=traderepublic rows=1523
INFO transactions_new source=traderepublic count=37
```

Never log:

- API keys
- API secrets
- passphrases
- OAuth tokens
- Authorization headers
- private credentials

---

# 26. Configuration

Use environment variables.

Example:

```text
DATA_DIR=/data

SYNC_INTERVAL=10m

OKX_ENABLED=true
OKX_API_KEY=
OKX_API_SECRET=
OKX_API_PASSPHRASE=

COINBASE_ENABLED=true
COINBASE_API_KEY=
COINBASE_API_SECRET=

TRADE_REPUBLIC_ENABLED=true
TRADE_REPUBLIC_IMPORT_DIR=/data/import/traderepublic

WEALTHFOLIO_URL=
WEALTHFOLIO_API_KEY=

INITIAL_LOOKBACK=30d
```

Only include credentials that are actually required by the verified APIs.

Create:

```text
.env.example
```

with placeholders only.

---

# 27. Docker

Create a multi-stage Dockerfile.

Requirements:

- minimal final image
- non-root user
- persistent `/data`
- graceful SIGTERM handling
- healthcheck if practical

Docker Compose should mount:

```yaml
volumes:
  - ./data:/data
  - ./imports/traderepublic:/data/import/traderepublic
```

The application must survive container restarts.

---

# 28. Security

The application must be designed for personal financial data.

Implement/document:

- read-only exchange API keys
- no withdrawal permissions
- no trading permissions
- no credential logging
- HTTPS for external APIs
- `.env` excluded from git
- database excluded from git
- imported Trade Republic documents excluded from git
- minimal Wealthfolio permissions

Never store credentials in source code.

---

# 29. Tests

Create comprehensive tests.

No tests should call real external services.

Use mocked HTTP servers.

### OKX

Test:

- signing
- authentication
- pagination
- parsing
- normalization
- errors
- rate limits
- deduplication

### Coinbase

Test:

- authentication
- pagination
- parsing
- normalization
- errors
- deduplication

### Trade Republic

Create fixtures under:

```text
tests/fixtures/traderepublic/
```

Test:

- CSV parsing
- semicolon CSV
- comma CSV
- UTF-8
- quoted fields
- localized dates
- localized decimal separators
- BUY
- SELL
- DIVIDEND
- INTEREST
- FEE
- TAX
- DEPOSIT
- WITHDRAWAL
- malformed rows
- duplicate rows
- duplicate files
- overlapping exports

Do not pretend synthetic fixtures are official Trade Republic examples.

Clearly label synthetic fixtures.

---

# 30. Integration tests

Test the entire pipeline with mocked services:

### Test 1

First OKX sync:

```text
API → normalize → SQLite → Wealthfolio
```

Expected:

```text
new transactions exported
```

### Test 2

Run again.

Expected:

```text
no duplicate transactions
```

### Test 3

Wealthfolio unavailable.

Expected:

```text
transactions remain pending
```

### Test 4

Wealthfolio returns HTTP 500.

Expected:

```text
transactions retry later
```

### Test 5

Restart application.

Expected:

```text
no duplicate exports
```

### Test 6

Import Trade Republic file.

Expected:

```text
transactions inserted
```

### Test 7

Import same file again.

Expected:

```text
zero new transactions
```

### Test 8

Import a different file containing the same transactions.

Expected:

```text
duplicates detected
```

### Test 9

One malformed Trade Republic row.

Expected:

```text
valid rows imported
malformed row recorded as error
```

---

# 31. Documentation

Create:

```text
README.md

docs/
  architecture.md
  configuration.md
  adding-connector.md
  adding-exporter.md
  trade-republic.md
  wealthfolio.md
```

README must explain:

- what the application does
- architecture
- supported sources
- Trade Republic file import
- supported destinations
- configuration
- Docker setup
- API credential setup
- Wealthfolio setup
- first sync
- deduplication
- troubleshooting
- security
- development
- testing

Include a Mermaid architecture diagram.

---

# 32. Extensibility

Adding a new connector should require only a new package such as:

```text
internal/connectors/kraken/
```

without changing the Wealthfolio exporter.

Adding a destination should require only:

```text
internal/exporters/ghostfolio/
```

without changing connectors.

Potential future sources:

```text
Kraken
Binance
Bitstamp
Interactive Brokers
DEGIRO
```

Potential future exporters:

```text
CSV
JSON
Webhook
PostgreSQL
Ghostfolio
Portfolio Performance
```

Do not implement these now.

---

# 33. Data correctness

This is financial data.

Correctness is more important than silently processing everything.

If the application cannot confidently interpret a transaction:

- preserve raw data
- record an error
- expose the error in status
- continue processing other transactions

Never silently convert an unknown transaction into an incorrect type.

Do not silently drop transactions.

---

# 34. Graceful shutdown

Handle:

```text
SIGINT
SIGTERM
```

correctly.

Stop:

- scheduler
- HTTP server
- active synchronization

using context cancellation.

Do not corrupt the SQLite database.

---

# 35. Implementation process

Work incrementally.

## Phase 1 — Repository foundation

Create:

- Go module
- project structure
- configuration
- logging
- models
- interfaces

Make it compile.

## Phase 2 — Database

Implement:

- migrations
- transactions
- sync states
- sync runs
- exports
- import files
- deduplication

Add tests.

## Phase 3 — OKX

Inspect official documentation.

Implement connector.

Add mocked tests.

## Phase 4 — Coinbase

Inspect official documentation.

Implement connector.

Add mocked tests.

## Phase 5 — Trade Republic

Implement file importer.

Start with verified CSV format.

Implement:

- directory scanning
- SHA-256
- parser
- normalization
- deduplication
- import tracking
- error handling

## Phase 6 — Wealthfolio

Inspect the actual current Wealthfolio source/API/import mechanism.

Implement the correct exporter.

Do not invent endpoints.

## Phase 7 — Scheduler and HTTP API

Implement:

- scheduler
- manual sync
- status
- health
- CLI

## Phase 8 — Docker

Implement:

- Dockerfile
- Compose
- persistent data
- Trade Republic import volume

## Phase 9 — Hardening

Run:

```bash
gofmt -w .
go vet ./...
go test ./...
go build ./...
docker build .
docker compose config
```

Fix every issue.

---

# 36. Acceptance criteria

The project is complete only when:

- Go build succeeds.
- Go tests pass.
- `go vet` passes.
- Docker builds.
- Docker Compose configuration is valid.
- SQLite persists across restarts.
- OKX synchronization works against the verified current API.
- Coinbase synchronization works against the verified current API.
- Trade Republic exports can be imported.
- Re-importing the same Trade Republic file creates no duplicates.
- Overlapping Trade Republic exports create no duplicates.
- Exchange transactions are idempotent.
- Wealthfolio imports are idempotent.
- Failed Wealthfolio imports can be retried.
- One connector failing does not stop other connectors.
- Credentials never appear in logs.
- The service can recover from a restart.
- README documents the complete setup.

---

# 37. Final report

When implementation is complete, provide a concise report containing:

1. Architecture.
2. Files/packages created.
3. APIs actually used.
4. Wealthfolio integration mechanism.
5. Database schema.
6. Deduplication strategy.
7. Trade Republic formats supported.
8. Environment variables.
9. Docker usage.
10. Tests executed and results.
11. Known limitations.
12. Recommended next steps.

Do not claim something works unless it was actually implemented and tested.

If a source API or Trade Republic file format cannot be verified, clearly state that instead of fabricating an implementation.

The final code should be maintainable by another Go developer who has never seen this project before.