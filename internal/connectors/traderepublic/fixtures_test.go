package traderepublic

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/shopspring/decimal"

	"github.com/gyzzako/wealthfolio-sync/internal/connectors"
	"github.com/gyzzako/wealthfolio-sync/internal/database"
)

// fixturesDir is the repository-root fixtures directory (see
// tests/fixtures/traderepublic/README.md — every file there is synthetic).
const fixturesDir = "../../../tests/fixtures/traderepublic"

type fixtureRow struct {
	externalID string
	typ        string
	asset      string
	amount     decimal.Decimal
	fee        decimal.Decimal
	timestamp  int64
}

// populateDir copies the named fixture files into a temp import dir and
// points TRADE_REPUBLIC_IMPORT_DIR at it.
func populateDir(t *testing.T, names ...string) {
	t.Helper()
	dir := setupDir(t)
	for _, name := range names {
		data, err := os.ReadFile(filepath.Join(fixturesDir, name))
		if err != nil {
			t.Fatalf("read fixture %s: %v", name, err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
			t.Fatalf("write fixture %s: %v", name, err)
		}
	}
}

func syncFixtures(t *testing.T, names ...string) (*database.DB, connectors.SyncResult) {
	t.Helper()
	populateDir(t, names...)
	db := openTestDB(t)
	c := New(db, false)
	res, err := c.Sync(context.Background(), connectors.SyncState{})
	if err != nil {
		t.Fatalf("sync fixtures: %v", err)
	}
	return db, res
}

func queryFixtureRows(t *testing.T, db *database.DB) []fixtureRow {
	t.Helper()
	rows, err := db.Query("SELECT external_id, type, asset, amount, fee, timestamp FROM transactions ORDER BY external_id")
	if err != nil {
		t.Fatalf("query transactions: %v", err)
	}
	defer rows.Close()
	var out []fixtureRow
	for rows.Next() {
		var r fixtureRow
		var amt, fee string
		if err := rows.Scan(&r.externalID, &r.typ, &r.asset, &amt, &fee, &r.timestamp); err != nil {
			t.Fatalf("scan row: %v", err)
		}
		if amt != "" {
			if d, err := decimal.NewFromString(amt); err == nil {
				r.amount = d
			}
		}
		if fee != "" {
			if d, err := decimal.NewFromString(fee); err == nil {
				r.fee = d
			}
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate rows: %v", err)
	}
	return out
}

func findFixtureRow(rows []fixtureRow, externalID string) *fixtureRow {
	for i := range rows {
		if rows[i].externalID == externalID {
			return &rows[i]
		}
	}
	return nil
}

func importFileStatus(t *testing.T, db *database.DB) string {
	t.Helper()
	var status string
	if err := db.QueryRow("SELECT status FROM import_files ORDER BY rowid LIMIT 1").Scan(&status); err != nil {
		t.Fatalf("read import_files status: %v", err)
	}
	return status
}

func importFileCount(t *testing.T, db *database.DB) int {
	t.Helper()
	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM import_files").Scan(&n); err != nil {
		t.Fatalf("count import_files: %v", err)
	}
	return n
}

// Spec §29: CSV parsing + all supported transaction types, one row each.
func TestFixtureCommaTypesFile(t *testing.T) {
	db, res := syncFixtures(t, "synthetic-comma-types.csv")

	if res.NewCount != 8 {
		t.Errorf("expected 8 new transactions, got %d (errors=%d dup=%d)", res.NewCount, res.Errors, res.Duplicates)
	}
	for _, typ := range []string{"BUY", "SELL", "DIVIDEND", "INTEREST", "FEE", "TAX", "DEPOSIT", "WITHDRAWAL"} {
		if res.ByType[typ] != 1 {
			t.Errorf("expected 1 %s transaction in breakdown, got %v", typ, res.ByType)
		}
	}

	wantIDs := []string{"fix-buy", "fix-sell", "fix-dividend", "fix-interest", "fix-fee", "fix-tax", "fix-deposit", "fix-withdrawal"}
	rows := queryFixtureRows(t, db)
	if len(rows) != 8 {
		t.Fatalf("expected 8 rows in DB, got %d", len(rows))
	}
	for _, id := range wantIDs {
		if findFixtureRow(rows, id) == nil {
			t.Errorf("missing transaction %s", id)
		}
	}
}

// Spec §29: semicolon-delimited CSV.
func TestFixtureSemicolonCSV(t *testing.T) {
	db, res := syncFixtures(t, "synthetic-semicolon.csv")

	if res.NewCount != 8 {
		t.Errorf("expected 8 new transactions, got %d (errors=%d dup=%d)", res.NewCount, res.Errors, res.Duplicates)
	}
	for _, typ := range []string{"BUY", "SELL", "DIVIDEND", "INTEREST", "FEE", "TAX", "DEPOSIT", "WITHDRAWAL"} {
		if res.ByType[typ] != 1 {
			t.Errorf("expected 1 %s transaction in breakdown, got %v", typ, res.ByType)
		}
	}
	if len(queryFixtureRows(t, db)) != 8 {
		t.Errorf("expected 8 rows in DB")
	}
}

// Spec §29: UTF-8 content round-trips through the parser.
func TestFixtureUTF8(t *testing.T) {
	db, res := syncFixtures(t, "synthetic-utf8.csv")

	if res.NewCount != 2 {
		t.Fatalf("expected 2 new transactions, got %d (errors=%d)", res.NewCount, res.Errors)
	}
	rows := queryFixtureRows(t, db)
	r1, r2 := findFixtureRow(rows, "fix-utf8-1"), findFixtureRow(rows, "fix-utf8-2")
	if r1 == nil || r2 == nil {
		t.Fatal("missing transactions")
	}
	if r1.asset != "ACCIÓN" {
		t.Errorf("expected asset ACCIÓN, got %q", r1.asset)
	}
	if r2.asset != "GRÖE" {
		t.Errorf("expected asset GRÖE, got %q", r2.asset)
	}
}

// Spec §29: quoted fields with commas and semicolons round-trip.
func TestFixtureQuotedFields(t *testing.T) {
	db, res := syncFixtures(t, "synthetic-quoted.csv")

	if res.NewCount != 2 {
		t.Fatalf("expected 2 new transactions, got %d (errors=%d)", res.NewCount, res.Errors)
	}
	rows := queryFixtureRows(t, db)
	r1, r2 := findFixtureRow(rows, "fix-quoted-1"), findFixtureRow(rows, "fix-quoted-2")
	if r1 == nil || r2 == nil {
		t.Fatal("missing transactions")
	}
	if r1.asset != "AB,C" {
		t.Errorf("expected asset AB,C, got %q", r1.asset)
	}
	if r2.asset != "X;Y" {
		t.Errorf("expected asset X;Y, got %q", r2.asset)
	}
}

// Spec §29: localized dates (DD.MM.YYYY and DD.MM.YYYY HH:MM:SS).
func TestFixtureLocalizedDates(t *testing.T) {
	db, res := syncFixtures(t, "synthetic-localized-dates.csv")

	if res.NewCount != 3 {
		t.Fatalf("expected 3 new transactions, got %d (errors=%d)", res.NewCount, res.Errors)
	}
	rows := queryFixtureRows(t, db)

	want := map[string]time.Time{
		"fix-ld-1": time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
		"fix-ld-2": time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC),
		"fix-ld-3": time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC),
	}
	for id, ts := range want {
		r := findFixtureRow(rows, id)
		if r == nil {
			t.Fatalf("missing transaction %s", id)
		}
		if r.timestamp != ts.UnixMilli() {
			t.Errorf("%s: expected timestamp %v (%d), got %d", id, ts.Format("2006-01-02 15:04:05"), ts.UnixMilli(), r.timestamp)
		}
	}
}

// Spec §29: localized decimal and thousands separators, incl. a negative amount.
func TestFixtureLocalizedDecimals(t *testing.T) {
	db, res := syncFixtures(t, "synthetic-localized-decimals.csv")

	if res.NewCount != 4 {
		t.Fatalf("expected 4 new transactions, got %d (errors=%d)", res.NewCount, res.Errors)
	}
	rows := queryFixtureRows(t, db)

	wantAmount := map[string]decimal.Decimal{
		"fix-dec-1": decimal.RequireFromString("1234.56"),  // 1.234,56
		"fix-dec-2": decimal.RequireFromString("1234.56"),  // 1234,56
		"fix-dec-3": decimal.RequireFromString("1234.56"),  // 1,234.56
		"fix-dec-4": decimal.RequireFromString("-1234.56"), // -1.234,56
	}
	for id, want := range wantAmount {
		r := findFixtureRow(rows, id)
		if r == nil {
			t.Fatalf("missing transaction %s", id)
		}
		if !r.amount.Equal(want) {
			t.Errorf("%s: expected amount %s, got %s", id, want, r.amount)
		}
	}

	// Fee with a decimal comma (1,50) must parse too.
	r1 := findFixtureRow(rows, "fix-dec-1")
	if r1 == nil || !r1.fee.Equal(decimal.RequireFromString("1.50")) {
		t.Errorf("expected fee 1.50 for fix-dec-1, got %v", r1)
	}
}

// Spec §29: malformed row is recorded as an error; valid rows import.
func TestFixtureMalformedRow(t *testing.T) {
	db, res := syncFixtures(t, "synthetic-malformed.csv")

	if res.NewCount != 2 {
		t.Errorf("expected 2 new transactions, got %d", res.NewCount)
	}
	if res.Errors != 1 {
		t.Errorf("expected 1 error (malformed row), got %d", res.Errors)
	}
	if status := importFileStatus(t, db); status != "partial" {
		t.Errorf("expected import_files status partial, got %s", status)
	}
	if r := findFixtureRow(queryFixtureRows(t, db), "fix-mal-3"); r != nil {
		t.Errorf("malformed row must not import, got %v", r)
	}
}

// Spec §29: the same transaction listed twice in one file is a duplicate.
func TestFixtureDuplicateRows(t *testing.T) {
	db, res := syncFixtures(t, "synthetic-duplicate-rows.csv")

	if res.NewCount != 2 {
		t.Errorf("expected 2 new transactions, got %d", res.NewCount)
	}
	if res.Duplicates != 1 {
		t.Errorf("expected 1 duplicate, got %d", res.Duplicates)
	}
	if len(queryFixtureRows(t, db)) != 2 {
		t.Errorf("expected 2 rows in DB")
	}
}

// Spec §29: the same file under two names is skipped once (file hash dedup).
func TestFixtureDuplicateFiles(t *testing.T) {
	db, res := syncFixtures(t, "synthetic-duplicate-a.csv", "synthetic-duplicate-b.csv")

	if res.NewCount != 2 {
		t.Errorf("expected 2 new transactions (one unique file), got %d", res.NewCount)
	}
	if res.Duplicates != 0 {
		t.Errorf("expected 0 duplicates, got %d", res.Duplicates)
	}
	if n := importFileCount(t, db); n != 1 {
		t.Errorf("expected 1 import_files row, got %d", n)
	}
}

// Spec §29: two files overlapping on transactions detect duplicates.
func TestFixtureOverlappingExports(t *testing.T) {
	db, res := syncFixtures(t, "synthetic-overlap-a.csv", "synthetic-overlap-b.csv")

	if res.NewCount != 4 {
		t.Errorf("expected 4 new transactions, got %d", res.NewCount)
	}
	if res.Duplicates != 2 {
		t.Errorf("expected 2 duplicates, got %d", res.Duplicates)
	}
	if n := importFileCount(t, db); n != 2 {
		t.Errorf("expected 2 import_files rows, got %d", n)
	}
	rows := queryFixtureRows(t, db)
	for _, id := range []string{"fix-ov-1", "fix-ov-2", "fix-ov-3", "fix-ov-4"} {
		if findFixtureRow(rows, id) == nil {
			t.Errorf("missing transaction %s", id)
		}
	}
}
