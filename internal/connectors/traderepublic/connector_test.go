package traderepublic

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/shopspring/decimal"

	"github.com/gyzzako/wealthfolio-sync/internal/connectors"
	"github.com/gyzzako/wealthfolio-sync/internal/database"
)

func openTestDB(t *testing.T) *database.DB {
	t.Helper()
	db, err := database.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	if err := database.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return db
}

func writeCSV(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write csv: %v", err)
	}
	return path
}

func setupDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("TRADE_REPUBLIC_IMPORT_DIR", dir)
	return dir
}

const validCSV = `datetime,type,asset_class,symbol,shares,price,amount,fee,tax,currency,transaction_id
2026-01-02T03:00:00Z,BUY,stocks,AAPL,10,150.00,1500.00,1.50,0,USD,txn-001
2026-01-03T03:00:00Z,SELL,stocks,AAPL,5,155.00,775.00,0.75,,USD,txn-002
`

func TestName(t *testing.T) {
	c := New(openTestDB(t), false)
	if c.Name() != "traderepublic" {
		t.Fatalf("expected traderepublic, got %s", c.Name())
	}
}

func TestImportsValidCSV(t *testing.T) {
	db := openTestDB(t)
	dir := setupDir(t)
	writeCSV(t, dir, "transactions.csv", validCSV)

	c := New(db, false)
	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "traderepublic"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if res.NewCount != 2 {
		t.Errorf("expected 2 new transactions, got %d (errors=%d dup=%d)", res.NewCount, res.Errors, res.Duplicates)
	}
	if res.ByType["BUY"] != 1 || res.ByType["SELL"] != 1 {
		t.Errorf("expected BUY=1 and SELL=1 in breakdown, got %v", res.ByType)
	}

	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM transactions WHERE source='traderepublic'").Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 2 {
		t.Errorf("expected 2 rows in db, got %d", count)
	}

	var lastTS int64
	if err := db.QueryRow("SELECT last_timestamp FROM sync_states WHERE source='traderepublic'").Scan(&lastTS); err != nil {
		t.Fatalf("sync state: %v", err)
	}
	if lastTS <= 0 {
		t.Errorf("expected a positive last_timestamp, got %d", lastTS)
	}
}

func TestSkipsAlreadyProcessedFile(t *testing.T) {
	db := openTestDB(t)
	dir := setupDir(t)
	writeCSV(t, dir, "transactions.csv", validCSV)

	c := New(db, false)
	ctx := context.Background()

	res1, err := c.Sync(ctx, connectors.SyncState{Source: "traderepublic"})
	if err != nil {
		t.Fatalf("sync 1: %v", err)
	}
	if res1.NewCount != 2 {
		t.Fatalf("expected 2 new, got %d", res1.NewCount)
	}

	res2, err := c.Sync(ctx, connectors.SyncState{Source: "traderepublic"})
	if err != nil {
		t.Fatalf("sync 2: %v", err)
	}
	if res2.NewCount != 0 || res2.Duplicates != 0 || res2.Errors != 0 {
		t.Errorf("expected all-zero on re-run, got new=%d dup=%d err=%d", res2.NewCount, res2.Duplicates, res2.Errors)
	}
}

func TestMalformedRowIsRecordedAsError(t *testing.T) {
	db := openTestDB(t)
	dir := setupDir(t)
	writeCSV(t, dir, "bad.csv", `datetime,type,asset_class,symbol,shares,price,amount,fee,tax,currency,transaction_id
not-a-date,BUY,stocks,AAPL,10,150.00,1500.00,1.50,0,USD,txn-001
2026-01-02T03:00:00Z,BUY,stocks,AAPL,not-a-number,150.00,1500.00,1.50,0,USD,txn-002
`)

	c := New(db, false)
	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "traderepublic"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if res.Errors != 2 {
		t.Errorf("expected 2 errors, got %d", res.Errors)
	}
	if res.NewCount != 0 {
		t.Errorf("expected 0 new, got %d", res.NewCount)
	}
}

func TestMissingColumnFailsFile(t *testing.T) {
	db := openTestDB(t)
	dir := setupDir(t)
	writeCSV(t, dir, "missing.csv", `datetime,type,symbol,shares,price,amount,fee,currency,transaction_id
2026-01-02T03:00:00Z,BUY,AAPL,10,150.00,1500.00,1.50,USD,txn-001
`)

	c := New(db, false)
	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "traderepublic"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if res.Errors == 0 {
		t.Error("expected errors for missing column file")
	}
	if res.NewCount != 0 {
		t.Errorf("expected 0 new, got %d", res.NewCount)
	}
}

func TestNormalizeType(t *testing.T) {
	cases := map[string]string{
		"BUY":                      "BUY",
		"buy":                      "BUY",
		"SELL":                     "SELL",
		"sell":                     "SELL",
		"DEPOSIT":                  "DEPOSIT",
		"TRANSFER_INBOUND":         "DEPOSIT",
		"TRANSFER_INSTANT_INBOUND": "DEPOSIT",
		"WITHDRAWAL":               "WITHDRAWAL",
		"WITHDRAW":                 "WITHDRAWAL",
		"TRANSFER":                 "TRANSFER",
		"FEE":                      "FEE",
		"INTEREST":                 "INTEREST",
		"INTEREST_PAYMENT":         "INTEREST",
		"DIVIDEND":                 "DIVIDEND",
		"REWARD":                   "REWARD",
		"TAX":                      "TAX",
		"WHATEVER":                 "OTHER",
	}
	for raw, want := range cases {
		if got := normalizeType(raw); string(got) != want {
			t.Errorf("normalizeType(%q) = %s, want %s", raw, got, want)
		}
	}
}

func TestParseDateTime(t *testing.T) {
	for _, s := range []string{
		"2026-01-02T03:04:05Z",
		"2026-01-02T03:04:05",
		"2026-01-02 03:04:05",
		"2026-01-02",
	} {
		if _, err := parseDateTime(s); err != nil {
			t.Errorf("parseDateTime(%q) failed: %v", s, err)
		}
	}
	if _, err := parseDateTime("not-a-date"); err == nil {
		t.Error("expected error for invalid datetime")
	}
	if _, err := parseDateTime(""); err == nil {
		t.Error("expected error for empty datetime")
	}
}

func TestExternalIDRequired(t *testing.T) {
	db := openTestDB(t)
	dir := setupDir(t)
	writeCSV(t, dir, "noid.csv", `datetime,type,asset_class,symbol,shares,price,amount,fee,tax,currency,transaction_id
2026-01-02T03:00:00Z,BUY,stocks,AAPL,10,150.00,1500.00,1.50,0,USD,
`)

	c := New(db, false)
	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "traderepublic"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if res.Errors != 1 {
		t.Errorf("expected 1 error for missing transaction_id, got %d", res.Errors)
	}
	if res.NewCount != 0 {
		t.Errorf("expected 0 new, got %d", res.NewCount)
	}
}

func TestDryRunWritesNothing(t *testing.T) {
	db := openTestDB(t)
	dir := setupDir(t)
	writeCSV(t, dir, "transactions.csv", validCSV)

	c := New(db, true)
	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "traderepublic"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if res.NewCount != 2 {
		t.Errorf("expected 2 would-insert transactions, got %d (errors=%d dup=%d)", res.NewCount, res.Errors, res.Duplicates)
	}
	if res.ByType["BUY"] != 1 || res.ByType["SELL"] != 1 {
		t.Errorf("expected BUY=1 and SELL=1 in breakdown, got %v", res.ByType)
	}

	var txCount, importFileCount int
	if err := db.QueryRow("SELECT COUNT(*) FROM transactions WHERE source='traderepublic'").Scan(&txCount); err != nil {
		t.Fatalf("count: %v", err)
	}
	if txCount != 0 {
		t.Errorf("expected 0 transactions in db, got %d", txCount)
	}
	if err := db.QueryRow("SELECT COUNT(*) FROM import_files WHERE source='traderepublic'").Scan(&importFileCount); err != nil {
		t.Fatalf("import_files: %v", err)
	}
	if importFileCount != 0 {
		t.Errorf("expected no import_files rows in dry-run, got %d", importFileCount)
	}
	var stateCount int
	if err := db.QueryRow("SELECT COUNT(*) FROM sync_states WHERE source='traderepublic'").Scan(&stateCount); err != nil {
		t.Fatalf("sync_states: %v", err)
	}
	if stateCount != 0 {
		t.Errorf("expected no sync_states rows in dry-run, got %d", stateCount)
	}
}

func TestDryRunDoesNotReprocessAlreadyFullyProcessedFiles(t *testing.T) {
	db := openTestDB(t)
	dir := setupDir(t)
	writeCSV(t, dir, "transactions.csv", validCSV)

	real := New(db, false)
	if _, err := real.Sync(context.Background(), connectors.SyncState{Source: "traderepublic"}); err != nil {
		t.Fatalf("sync: %v", err)
	}

	// A dry run must not treat the processed file as new work.
	c := New(db, true)
	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "traderepublic"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if res.NewCount != 0 || res.Duplicates != 0 {
		t.Errorf("expected 0 new / 0 duplicates in dry-run over processed file, got new=%d dup=%d", res.NewCount, res.Duplicates)
	}
}

func TestImportFilesRecordedOnce(t *testing.T) {
	db := openTestDB(t)
	dir := setupDir(t)
	writeCSV(t, dir, "transactions.csv", validCSV)

	c := New(db, false)
	ctx := context.Background()
	if _, err := c.Sync(ctx, connectors.SyncState{Source: "traderepublic"}); err != nil {
		t.Fatalf("sync 1: %v", err)
	}
	// A second sync must not double-record the file.
	if _, err := c.Sync(ctx, connectors.SyncState{Source: "traderepublic"}); err != nil {
		t.Fatalf("sync 2: %v", err)
	}

	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM import_files WHERE source='traderepublic'").Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 1 {
		t.Errorf("expected exactly 1 import_files row, got %d", count)
	}
}

func TestEmptyNumericCellsImportAsZero(t *testing.T) {
	db := openTestDB(t)
	dir := setupDir(t)
	writeCSV(t, dir, "cash.csv", `datetime,type,asset_class,symbol,shares,price,amount,fee,tax,currency,transaction_id
2026-04-15T03:00:00Z,TRANSFER_INSTANT_INBOUND,,,,,250.00,,,EUR,txn-cash-001
2026-04-16T03:00:00Z,BUY,stocks,AAPL,10,150.00,1500.00,,0,EUR,txn-trade-001
`)

	c := New(db, false)
	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "traderepublic"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if res.Errors != 0 {
		t.Errorf("expected 0 errors, got %d", res.Errors)
	}
	if res.NewCount != 2 {
		t.Fatalf("expected 2 new transactions, got %d (errors=%d dup=%d)", res.NewCount, res.Errors, res.Duplicates)
	}

	var (
		cashType, cashCurrency                  string
		cashQty, cashPrice, cashFee, cashAmount string
	)
	err = db.QueryRow(`SELECT type, quantity, price, fee, amount, quote_currency FROM transactions WHERE external_id='txn-cash-001'`).Scan(&cashType, &cashQty, &cashPrice, &cashFee, &cashAmount, &cashCurrency)
	if err != nil {
		t.Fatalf("cash row: %v", err)
	}
	if cashType != "DEPOSIT" {
		t.Errorf("cash row type = %s, want DEPOSIT", cashType)
	}
	if cashQty != "0" || cashPrice != "0" || cashFee != "0" {
		t.Errorf("cash row zero cells not parsed as 0: qty=%s price=%s fee=%s", cashQty, cashPrice, cashFee)
	}
	amount, err := decimal.NewFromString(cashAmount)
	if err != nil {
		t.Fatalf("invalid stored amount %q: %v", cashAmount, err)
	}
	want, _ := decimal.NewFromString("250.00")
	if !amount.Equal(want) {
		t.Errorf("cash row amount = %s, want 250.00", cashAmount)
	}

	var tradeType string
	err = db.QueryRow(`SELECT type FROM transactions WHERE external_id='txn-trade-001'`).Scan(&tradeType)
	if err != nil {
		t.Fatalf("trade row: %v", err)
	}
	if tradeType != "BUY" {
		t.Errorf("trade row type = %s, want BUY", tradeType)
	}
}

func TestEmptyAmountRowImportsWithZeroAmount(t *testing.T) {
	db := openTestDB(t)
	dir := setupDir(t)
	writeCSV(t, dir, "migration.csv", `datetime,type,asset_class,symbol,shares,price,amount,fee,tax,currency,transaction_id
2026-05-01T03:00:00Z,MIGRATION,stocks,AAPL,100,5.00,,,0,EUR,txn-migration-001
2026-05-02T03:00:00Z,BUY,stocks,AAPL,10,150.00,1500.00,1.50,0,EUR,txn-trade-001
`)

	c := New(db, false)
	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "traderepublic"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if res.Errors != 0 {
		t.Errorf("expected 0 errors, got %d", res.Errors)
	}
	if res.NewCount != 2 {
		t.Errorf("expected 2 new transactions, got %d", res.NewCount)
	}
	var amount string
	err = db.QueryRow(`SELECT amount FROM transactions WHERE source='traderepublic' AND external_id='txn-migration-001'`).Scan(&amount)
	if err != nil {
		t.Fatalf("migration row must be imported: %v", err)
	}
	if amount != "0" {
		t.Errorf("empty-amount row parsed as %s, want 0", amount)
	}
}

func TestPartialFileIsReprocessedOnNextSync(t *testing.T) {
	db := openTestDB(t)
	dir := setupDir(t)
	writeCSV(t, dir, "partial.csv", `datetime,type,asset_class,symbol,shares,price,amount,fee,tax,currency,transaction_id
not-a-date,BUY,stocks,AAPL,10,150.00,1500.00,1.50,0,EUR,txn-bad
2026-01-02T03:00:00Z,BUY,stocks,AAPL,10,150.00,1500.00,1.50,0,EUR,txn-good
`)

	c := New(db, false)
	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "traderepublic"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if res.NewCount != 1 || res.Errors != 1 {
		t.Fatalf("first sync: want NewCount=1 Errors=1, got NewCount=%d Errors=%d", res.NewCount, res.Errors)
	}
	var status string
	if err := db.QueryRow(`SELECT status FROM import_files WHERE source='traderepublic'`).Scan(&status); err != nil {
		t.Fatalf("import_files row: %v", err)
	}
	if status != "partial" {
		t.Errorf("partial file status = %s, want partial", status)
	}

	res, err = c.Sync(context.Background(), connectors.SyncState{Source: "traderepublic"})
	if err != nil {
		t.Fatalf("second sync: %v", err)
	}
	if res.Duplicates != 1 || res.Errors != 1 || res.NewCount != 0 {
		t.Errorf("second sync: want Duplicates=1 Errors=1 NewCount=0, got Duplicates=%d Errors=%d NewCount=%d", res.Duplicates, res.Errors, res.NewCount)
	}
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM transactions WHERE source='traderepublic'`).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 1 {
		t.Errorf("partial file re-import must not duplicate rows, got %d transactions", count)
	}
}

func TestCardTransactionsImportBySign(t *testing.T) {
	db := openTestDB(t)
	dir := setupDir(t)
	writeCSV(t, dir, "cards.csv", `datetime,type,asset_class,symbol,shares,price,amount,fee,tax,currency,transaction_id
2026-10-07T03:00:00Z,CARD_TRANSACTION,cards,,,,-42.00,,,EUR,card-001
2026-10-08T03:00:00Z,CARD_TRANSACTION_INTERNATIONAL,cards,,,,1499.99,,,EUR,card-002
2026-10-09T03:00:00Z,CARD_TRANSACTION,cards,,,,0.00,,,EUR,card-003
2026-10-10T03:00:00Z,BUY,stocks,AAPL,10,150.00,1500.00,1.50,0,EUR,txn-001
`)

	c := New(db, false)
	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "traderepublic"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if res.NewCount != 4 {
		t.Errorf("expected 4 new (3 card rows + 1 trade), got %d (errors=%d dup=%d)", res.NewCount, res.Errors, res.Duplicates)
	}
	if res.Errors != 0 {
		t.Errorf("expected 0 errors, got %d", res.Errors)
	}

	var (
		type1, type2, type3 string
		amt1, amt2, amt3    string
	)
	if err := db.QueryRow(`SELECT type, amount FROM transactions WHERE external_id='card-001'`).Scan(&type1, &amt1); err != nil {
		t.Fatalf("card-001: %v", err)
	}
	if err := db.QueryRow(`SELECT type, amount FROM transactions WHERE external_id='card-002'`).Scan(&type2, &amt2); err != nil {
		t.Fatalf("card-002: %v", err)
	}
	if err := db.QueryRow(`SELECT type, amount FROM transactions WHERE external_id='card-003'`).Scan(&type3, &amt3); err != nil {
		t.Fatalf("card-003: %v", err)
	}
	if type1 != "WITHDRAWAL" {
		t.Errorf("negative card amount should import as WITHDRAWAL, got %s", type1)
	}
	if type2 != "DEPOSIT" {
		t.Errorf("positive card amount (refund) should import as DEPOSIT, got %s", type2)
	}
	if type3 != "OTHER" {
		t.Errorf("zero card amount should import as OTHER, got %s", type3)
	}
	if amt1 != "-42" && amt1 != "-42.00" {
		t.Errorf("card-001 amount should preserve the negative sign, got %s", amt1)
	}
	if amt2 != "1499.99" {
		t.Errorf("card-002 amount should preserve the positive sign, got %s", amt2)
	}
	var tradeType string
	if err := db.QueryRow(`SELECT type FROM transactions WHERE external_id='txn-001'`).Scan(&tradeType); err != nil {
		t.Fatalf("txn-001: %v", err)
	}
	if tradeType != "BUY" {
		t.Errorf("trade row should still import as BUY, got %s", tradeType)
	}
}

func TestRowDescriptionIsKeptInMetadata(t *testing.T) {
	db := openTestDB(t)
	dir := setupDir(t)
	writeCSV(t, dir, "desc.csv", `datetime,type,asset_class,symbol,shares,price,amount,fee,tax,currency,transaction_id,description
2026-10-07T03:00:00Z,CARD_TRANSACTION,cards,,,,-42.00,,,EUR,card-001,LOREM IPSUM STORE
2026-10-08T03:00:00Z,BUY,stocks,AAPL,10,150.00,1500.00,1.50,0,EUR,txn-001,BOULANGER WARGINAIRE
`)

	c := New(db, false)
	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "traderepublic"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if res.NewCount != 2 {
		t.Errorf("expected 2 new, got %d (errors=%d dup=%d)", res.NewCount, res.Errors, res.Duplicates)
	}

	var metadata string
	if err := db.QueryRow(`SELECT metadata FROM transactions WHERE external_id='card-001'`).Scan(&metadata); err != nil {
		t.Fatalf("card-001: %v", err)
	}
	if !strings.Contains(metadata, "LOREM IPSUM STORE") {
		t.Errorf("card row metadata should carry the description, got: %s", metadata)
	}
	if err := db.QueryRow(`SELECT metadata FROM transactions WHERE external_id='txn-001'`).Scan(&metadata); err != nil {
		t.Fatalf("txn-001: %v", err)
	}
	if !strings.Contains(metadata, "BOULANGER WARGINAIRE") {
		t.Errorf("trade row metadata should carry the description, got: %s", metadata)
	}
}
