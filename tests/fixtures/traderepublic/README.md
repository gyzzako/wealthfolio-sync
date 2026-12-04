# Synthetic Trade Republic fixtures

Everything under `tests/fixtures/traderepublic/` is **synthetic** — invented
for testing this connector. None of these files is an official Trade Republic
export. The real Trade Republic export format is not verified in this
repository (spec §10, "Trade Republic formats": the exact format must not be
guessed). If a real sample export is added later, these fixtures must not be
treated as a reference for it.

Column contract enforced by the connector (see
`internal/connectors/traderepublic/connector.go`):

- UTF-8 text
- comma- or semicolon-delimited CSV, quoted fields supported
- required columns (case-insensitive, any column order):
  `datetime, type, asset_class, symbol, shares, price, amount, fee, tax, currency, transaction_id`
- optional columns: `account_type` (account identifier), `description`
- datetimes: RFC3339 / `2006-01-02T15:04:05` / `2006-01-02 15:04:05` /
  `2006-01-02` / `02.01.2006` / `02.01.2006 15:04:05`
- numerics: plain decimal (`1500.00`) or localized (`1.234,56`, `1234,56`,
  `1,234.56`, `1 234,56`)

## Fixture files

All fixture names carry the `synthetic-` prefix on purpose.

| File | Purpose |
|------|---------|
| `synthetic-comma-types.csv` | CSV parsing: one row per supported type (BUY, SELL, DIVIDEND, INTEREST, FEE, TAX, DEPOSIT, WITHDRAWAL) |
| `synthetic-semicolon.csv` | Semicolon-delimited CSV, same eight rows |
| `synthetic-utf8.csv` | UTF-8 content (non-ASCII symbols) |
| `synthetic-quoted.csv` | Quoted fields containing commas and semicolons |
| `synthetic-localized-dates.csv` | Localized dates (`02.01.2006` and `02.01.2006 15:04:05`) |
| `synthetic-localized-decimals.csv` | Localized decimal separators / thousands separators, incl. a negative amount |
| `synthetic-malformed.csv` | Valid rows + one row with a bad datetime |
| `synthetic-duplicate-rows.csv` | One transaction listed twice in a single file |
| `synthetic-duplicate-a.csv` / `synthetic-duplicate-b.csv` | Two files with identical content (duplicate files) |
| `synthetic-overlap-a.csv` / `synthetic-overlap-b.csv` | Two files overlapping on transactions |
