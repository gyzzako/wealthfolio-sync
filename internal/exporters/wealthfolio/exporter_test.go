package wealthfolio

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/example/wealthfolio-sync/internal/config"
	"github.com/example/wealthfolio-sync/internal/database"
	"github.com/example/wealthfolio-sync/internal/models"
	"github.com/shopspring/decimal"
)

func TestExporterExportNoTxns(t *testing.T) {
	db, err := database.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if err := database.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	dir := t.TempDir()
	cfg := &config.Config{WealthfolioURL: "http://example.com", WealthfolioExportDir: dir}
	exporter := New(db, cfg)
	if err := exporter.Export(context.Background()); err != nil {
		t.Fatalf("export returned error: %v", err)
	}
}

func TestExporterWritesCSVAndMarksExported(t *testing.T) {
	db, err := database.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if err := database.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	now := time.Now().Unix()
	qty, _ := decimal.NewFromString("1.5")
	price, _ := decimal.NewFromString("30000")
	amount, _ := decimal.NewFromString("45000")
	fee, _ := decimal.NewFromString("2.5")
	txn := models.Transaction{
		Source:        "okx",
		Account:       "account1",
		ExternalID:    "trade123",
		Type:          models.TxTypeBuy,
		Asset:         "BTC",
		Quantity:      qty,
		QuoteCurrency: "USD",
		Price:         price,
		Amount:        amount,
		Fee:           fee,
		FeeCurrency:   "USD",
		Timestamp:     now * 1000,
		CreatedAt:     now * 1000,
		UpdatedAt:     now * 1000,
	}
	if _, err := database.InsertTransaction(db, txn); err != nil {
		t.Fatalf("insert: %v", err)
	}

	dir := t.TempDir()
	cfg := &config.Config{WealthfolioExportDir: dir}
	exporter := New(db, cfg)

	if err := exporter.Export(context.Background()); err != nil {
		t.Fatalf("export: %v", err)
	}

	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(files) != 1 {
		t.Fatalf("expected 1 file, got %d", len(files))
	}

	data, err := os.ReadFile(filepath.Join(dir, files[0].Name()))
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	if !strings.Contains(string(data), "BUY") {
		t.Fatalf("expected CSV to contain BUY")
	}

	var exportedAt int64
	err = db.QueryRow("SELECT exported_at FROM transactions WHERE external_id=?", "trade123").Scan(&exportedAt)
	if err != nil {
		t.Fatalf("scan exported_at: %v", err)
	}
	if exportedAt == 0 {
		t.Fatalf("transaction not marked exported")
	}

	if err := exporter.Export(context.Background()); err != nil {
		t.Fatalf("export again: %v", err)
	}
	files, err = os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(files) != 1 {
		t.Fatalf("expected idempotency - still 1 file, got %d", len(files))
	}
}

func TestExporterCSVFormat(t *testing.T) {
	db, err := database.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if err := database.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	dir := t.TempDir()
	cfg := &config.Config{WealthfolioExportDir: dir}
	exporter := New(db, cfg)

	now := time.Now().Unix()
	buy, _ := decimal.NewFromString("1.5")
	price, _ := decimal.NewFromString("30000")
	amount, _ := decimal.NewFromString("45000")
	fee, _ := decimal.NewFromString("2.5")
	if _, err := database.InsertTransaction(db, models.Transaction{
		Source: "okx", Account: "acc1", ExternalID: "buy1", Type: models.TxTypeBuy,
		Asset: "BTC", Quantity: buy, QuoteCurrency: "USD", Price: price, Amount: amount, Fee: fee,
		FeeCurrency: "USD", Timestamp: now * 1000, CreatedAt: now * 1000, UpdatedAt: now * 1000,
	}); err != nil {
		t.Fatalf("insert: %v", err)
	}

	if err := exporter.Export(context.Background()); err != nil {
		t.Fatalf("export: %v", err)
	}

	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(files) != 1 {
		t.Fatalf("expected 1 file, got %d", len(files))
	}

	data, err := os.ReadFile(filepath.Join(dir, files[0].Name()))
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	content := string(data)
	if !strings.Contains(content, "date,symbol,instrumentType,quantity,activityType") {
		t.Fatalf("missing expected header, got: %s", content)
	}
	if !strings.Contains(content, "BUY") {
		t.Fatalf("missing BUY activity, got: %s", content)
	}
	if strings.Contains(content, "\r") {
		t.Fatalf("CSV should not contain CRLF line endings")
	}
}

func TestExporterWritesCashMagnitudeForCashActivities(t *testing.T) {
	db, err := database.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if err := database.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	dir := t.TempDir()
	cfg := &config.Config{WealthfolioExportDir: dir}
	exporter := New(db, cfg)

	now := time.Now().Unix()
	withdrawal, _ := decimal.NewFromString("-42.00")
	deposit, _ := decimal.NewFromString("500.00")
	if _, err := database.InsertTransaction(db, models.Transaction{
		Source: "traderepublic", Account: "acc1", ExternalID: "w1", Type: models.TxTypeWithdrawal,
		QuoteCurrency: "EUR", Amount: withdrawal,
		Timestamp: now * 1000, CreatedAt: now * 1000, UpdatedAt: now * 1000,
	}); err != nil {
		t.Fatalf("insert withdrawal: %v", err)
	}
	if _, err := database.InsertTransaction(db, models.Transaction{
		Source: "traderepublic", Account: "acc1", ExternalID: "d1", Type: models.TxTypeDeposit,
		QuoteCurrency: "EUR", Amount: deposit,
		Timestamp: now * 1000, CreatedAt: now * 1000, UpdatedAt: now * 1000,
	}); err != nil {
		t.Fatalf("insert deposit: %v", err)
	}

	if err := exporter.Export(context.Background()); err != nil {
		t.Fatalf("export: %v", err)
	}

	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(files) != 1 {
		t.Fatalf("expected 1 file, got %d", len(files))
	}
	data, err := os.ReadFile(filepath.Join(dir, files[0].Name()))
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	content := string(data)
	// Wealthfolio documents WITHDRAWAL and DEPOSIT amounts as positive
	// magnitudes ("Cash: Decreases by amount" / "Cash: Increases by amount").
	if strings.Contains(content, "-42") {
		t.Fatalf("WITHDRAWAL amount must be a positive magnitude, got: %s", content)
	}
	if !strings.Contains(content, "42") {
		t.Fatalf("WITHDRAWAL magnitude missing, got: %s", content)
	}
	if !strings.Contains(content, "500") {
		t.Fatalf("DEPOSIT amount missing, got: %s", content)
	}
}

func TestExportIsIdempotent(t *testing.T) {
	db, err := database.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if err := database.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	now := time.Now().UnixMilli()
	qty, _ := decimal.NewFromString("1.5")
	price, _ := decimal.NewFromString("30000")
	amount, _ := decimal.NewFromString("45000")
	fee, _ := decimal.NewFromString("2.5")
	for _, externalID := range []string{"txn-a", "txn-b"} {
		if _, err := database.InsertTransaction(db, models.Transaction{
			Source: "okx", Account: "acc1", ExternalID: externalID, Type: models.TxTypeBuy,
			Asset: "BTC", Quantity: qty, QuoteCurrency: "USD", Price: price, Amount: amount, Fee: fee,
			FeeCurrency: "USD", Timestamp: now, CreatedAt: now, UpdatedAt: now,
		}); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}

	dir := t.TempDir()
	cfg := &config.Config{WealthfolioExportDir: dir}
	exporter := New(db, cfg)

	if err := exporter.Export(context.Background()); err != nil {
		t.Fatalf("export: %v", err)
	}

	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(files) != 1 {
		t.Fatalf("expected 1 file, got %d", len(files))
	}
	fileName := files[0].Name()
	if !strings.HasPrefix(fileName, "wealthfolio_import_") || !strings.HasSuffix(fileName, ".csv") {
		t.Fatalf("unexpected filename: %s", fileName)
	}

	type exportRow struct {
		status        string
		destinationID string
		attempts      int
	}
	var rows []exportRow
	qrows, err := db.Query("SELECT status, COALESCE(destination_id, ''), attempts FROM exports ORDER BY transaction_id")
	if err != nil {
		t.Fatalf("query exports: %v", err)
	}
	for qrows.Next() {
		var r exportRow
		if err := qrows.Scan(&r.status, &r.destinationID, &r.attempts); err != nil {
			t.Fatalf("scan export row: %v", err)
		}
		rows = append(rows, r)
	}
	qrows.Close()
	if len(rows) != 2 {
		t.Fatalf("expected 2 export rows, got %d", len(rows))
	}
	for _, r := range rows {
		if r.status != database.ExportStatusExported {
			t.Fatalf("expected EXPORTED status, got %q", r.status)
		}
		if r.destinationID != fileName {
			t.Fatalf("expected destination_id %q, got %q", fileName, r.destinationID)
		}
	}

	exportedAt := map[string]int64{}
	for _, externalID := range []string{"txn-a", "txn-b"} {
		var ts int64
		err := db.QueryRow("SELECT exported_at FROM transactions WHERE external_id=?", externalID).Scan(&ts)
		if err != nil {
			t.Fatalf("scan exported_at: %v", err)
		}
		if ts <= 0 {
			t.Fatalf("transaction %s not marked exported", externalID)
		}
		exportedAt[externalID] = ts
	}

	if err := exporter.Export(context.Background()); err != nil {
		t.Fatalf("second export: %v", err)
	}

	files, err = os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(files) != 1 || files[0].Name() != fileName {
		t.Fatalf("expected same single file after second export, got %d files", len(files))
	}

	var rowCount int
	if err := db.QueryRow("SELECT COUNT(*) FROM exports").Scan(&rowCount); err != nil {
		t.Fatalf("count exports: %v", err)
	}
	if rowCount != 2 {
		t.Fatalf("expected 2 export rows after second export, got %d", rowCount)
	}

	var attemptsSum int
	if err := db.QueryRow("SELECT COALESCE(SUM(attempts), 0) FROM exports").Scan(&attemptsSum); err != nil {
		t.Fatalf("sum attempts: %v", err)
	}
	if attemptsSum != 2 {
		t.Fatalf("expected attempts to stay 2 (1 per row), got %d", attemptsSum)
	}

	for _, externalID := range []string{"txn-a", "txn-b"} {
		var ts int64
		if err := db.QueryRow("SELECT exported_at FROM transactions WHERE external_id=?", externalID).Scan(&ts); err != nil {
			t.Fatalf("scan exported_at: %v", err)
		}
		if ts != exportedAt[externalID] {
			t.Fatalf("exported_at changed after second export for %s", externalID)
		}
	}
}

func TestExportFailureLeavesRowsFailed(t *testing.T) {
	db, err := database.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if err := database.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	now := time.Now().UnixMilli()
	qty, _ := decimal.NewFromString("1.5")
	price, _ := decimal.NewFromString("30000")
	amount, _ := decimal.NewFromString("45000")
	fee, _ := decimal.NewFromString("2.5")
	if _, err := database.InsertTransaction(db, models.Transaction{
		Source: "okx", Account: "acc1", ExternalID: "failed-1", Type: models.TxTypeBuy,
		Asset: "BTC", Quantity: qty, QuoteCurrency: "USD", Price: price, Amount: amount, Fee: fee,
		FeeCurrency: "USD", Timestamp: now, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("insert: %v", err)
	}

	dir := t.TempDir()
	regularFile := filepath.Join(dir, "not-a-directory")
	if err := os.WriteFile(regularFile, []byte("x"), 0o644); err != nil {
		t.Fatalf("create regular file: %v", err)
	}
	cfg := &config.Config{WealthfolioExportDir: regularFile}
	exporter := New(db, cfg)

	if err := exporter.Export(context.Background()); err == nil {
		t.Fatalf("expected export to fail")
	}

	var status, errorText string
	var attempts int
	err = db.QueryRow("SELECT status, COALESCE(error, ''), attempts FROM exports WHERE destination=?", database.DestinationWealthfolioCSV).Scan(&status, &errorText, &attempts)
	if err != nil {
		t.Fatalf("scan export row: %v", err)
	}
	if status != database.ExportStatusFailed {
		t.Fatalf("expected FAILED status, got %q", status)
	}
	if errorText == "" {
		t.Fatalf("expected error text on FAILED row")
	}
	if attempts != 1 {
		t.Fatalf("expected attempts 1, got %d", attempts)
	}

	var exportedAt sql.NullInt64
	err = db.QueryRow("SELECT exported_at FROM transactions WHERE external_id=?", "failed-1").Scan(&exportedAt)
	if err != nil {
		t.Fatalf("scan exported_at: %v", err)
	}
	if exportedAt.Valid {
		t.Fatalf("expected exported_at to be unset, got %d", exportedAt.Int64)
	}

	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(files) != 1 || files[0].Name() != "not-a-directory" {
		t.Fatalf("expected only the original regular file, got %d files", len(files))
	}

	if err := exporter.Export(context.Background()); err == nil {
		t.Fatalf("expected second export to fail")
	}

	err = db.QueryRow("SELECT status, attempts FROM exports WHERE destination=?", database.DestinationWealthfolioCSV).Scan(&status, &attempts)
	if err != nil {
		t.Fatalf("scan export row: %v", err)
	}
	if status != database.ExportStatusFailed {
		t.Fatalf("expected FAILED status after second run, got %q", status)
	}
	if attempts != 2 {
		t.Fatalf("expected attempts 2 after re-queue, got %d", attempts)
	}

	files, err = os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(files) != 1 || files[0].Name() != "not-a-directory" {
		t.Fatalf("expected only the original regular file after second run, got %d files", len(files))
	}
}

// TestExportRestartConverges asserts the restart mid-flow scenario end to end:
// a row left EXPORTING by a crashed process is picked up, re-written, and
// converges to EXPORTED (exactly one row, one file, attempts incremented).
func TestExportRestartConverges(t *testing.T) {
	db, err := database.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if err := database.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	now := time.Now().UnixMilli()
	qty, _ := decimal.NewFromString("1.5")
	price, _ := decimal.NewFromString("30000")
	amount, _ := decimal.NewFromString("45000")
	fee, _ := decimal.NewFromString("2.5")
	if _, err := database.InsertTransaction(db, models.Transaction{
		Source: "okx", Account: "acc1", ExternalID: "restart-1", Type: models.TxTypeBuy,
		Asset: "BTC", Quantity: qty, QuoteCurrency: "USD", Price: price, Amount: amount, Fee: fee,
		FeeCurrency: "USD", Timestamp: now, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("insert: %v", err)
	}

	var txnID int64
	if err := db.QueryRow("SELECT id FROM transactions WHERE external_id=?", "restart-1").Scan(&txnID); err != nil {
		t.Fatalf("scan txn id: %v", err)
	}

	// Simulate a crashed run: a stale EXPORTING row (two attempts, no error).
	if _, err := db.Exec(
		`INSERT INTO exports(transaction_id, destination, destination_id, status, attempts, last_attempt, exported_at, error, created_at, updated_at) VALUES (?, ?, '', 'EXPORTING', 2, ?, NULL, NULL, ?, ?)`,
		txnID, database.DestinationWealthfolioCSV, now, now, now,
	); err != nil {
		t.Fatalf("seed stale row: %v", err)
	}

	dir := t.TempDir()
	cfg := &config.Config{WealthfolioExportDir: dir}
	exporter := New(db, cfg)

	if err := exporter.Export(context.Background()); err != nil {
		t.Fatalf("export: %v", err)
	}

	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(files) != 1 {
		t.Fatalf("expected 1 file, got %d", len(files))
	}

	var status string
	var attempts int
	var destinationID string
	err = db.QueryRow("SELECT status, attempts, COALESCE(destination_id, '') FROM exports WHERE transaction_id=? AND destination=?", txnID, database.DestinationWealthfolioCSV).Scan(&status, &attempts, &destinationID)
	if err != nil {
		t.Fatalf("scan export row: %v", err)
	}
	if status != database.ExportStatusExported {
		t.Fatalf("expected EXPORTED status, got %q", status)
	}
	if attempts != 3 {
		t.Fatalf("expected attempts 3 (2 stale preserved + 1), got %d", attempts)
	}
	if destinationID != files[0].Name() {
		t.Fatalf("expected destination_id %q, got %q", files[0].Name(), destinationID)
	}

	var exportedAt int64
	if err := db.QueryRow("SELECT exported_at FROM transactions WHERE id=?", txnID).Scan(&exportedAt); err != nil {
		t.Fatalf("scan exported_at: %v", err)
	}
	if exportedAt <= 0 {
		t.Fatalf("expected transaction exported_at to be set")
	}

	// A second run converges: no new file, no new rows, no attempts increment.
	if err := exporter.Export(context.Background()); err != nil {
		t.Fatalf("second export: %v", err)
	}
	files, err = os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(files) != 1 {
		t.Fatalf("expected still 1 file, got %d", len(files))
	}
	var rowCount int
	if err := db.QueryRow("SELECT COUNT(*) FROM exports WHERE transaction_id=?", txnID).Scan(&rowCount); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	if rowCount != 1 {
		t.Fatalf("expected 1 export row, got %d", rowCount)
	}
}

func TestExporterWritesDescriptionAsComment(t *testing.T) {
	db, err := database.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if err := database.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	dir := t.TempDir()
	cfg := &config.Config{WealthfolioExportDir: dir}
	exporter := New(db, cfg)

	now := time.Now().Unix()
	amount, _ := decimal.NewFromString("42.00")
	if _, err := database.InsertTransaction(db, models.Transaction{
		Source:        "traderepublic",
		Account:       "acc1",
		ExternalID:    "desc-001",
		Type:          models.TxTypeWithdrawal,
		QuoteCurrency: "EUR",
		Amount:        amount,
		Metadata:      map[string]string{"description": "DELHAIZE RECOGNE"},
		Timestamp:     now * 1000,
		CreatedAt:     now * 1000,
		UpdatedAt:     now * 1000,
	}); err != nil {
		t.Fatalf("insert: %v", err)
	}

	if err := exporter.Export(context.Background()); err != nil {
		t.Fatalf("export: %v", err)
	}

	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(files) != 1 {
		t.Fatalf("expected 1 file, got %d", len(files))
	}
	data, err := os.ReadFile(filepath.Join(dir, files[0].Name()))
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	content := string(data)
	if !strings.Contains(content, "DELHAIZE RECOGNE") {
		t.Fatalf("expected the purchase label in the comment, got: %s", content)
	}
	if strings.Contains(content, "imported:traderepublic:acc1:desc-001") {
		t.Fatalf("expected the description comment instead of the imported tag, got: %s", content)
	}
}

func TestExporterSplitsTransactionsBySource(t *testing.T) {
	db, err := database.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if err := database.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	now := time.Now().UnixMilli()
	qty, _ := decimal.NewFromString("1.5")
	price, _ := decimal.NewFromString("30000")
	amount, _ := decimal.NewFromString("45000")
	fee, _ := decimal.NewFromString("2.5")
	if _, err := database.InsertTransaction(db, models.Transaction{
		Source: "okx", Account: "acc1", ExternalID: "split-okx-1", Type: models.TxTypeBuy,
		Asset: "BTC", Quantity: qty, QuoteCurrency: "USD", Price: price, Amount: amount, Fee: fee,
		FeeCurrency: "USD", Timestamp: now, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("insert okx txn: %v", err)
	}
	if _, err := database.InsertTransaction(db, models.Transaction{
		Source: "traderepublic", Account: "acc2", ExternalID: "split-tr-1", Type: models.TxTypeBuy,
		Asset: "AAPL", Quantity: qty, QuoteCurrency: "EUR", Price: price, Amount: amount, Fee: fee,
		FeeCurrency: "EUR", Timestamp: now, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("insert traderepublic txn: %v", err)
	}

	dir := t.TempDir()
	cfg := &config.Config{WealthfolioExportDir: dir}
	exporter := New(db, cfg)

	if err := exporter.Export(context.Background()); err != nil {
		t.Fatalf("export: %v", err)
	}

	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(files) != 2 {
		t.Fatalf("expected 2 files (one per source), got %d", len(files))
	}
	nameBySource := map[string]string{}
	contentBySource := map[string]string{}
	for _, f := range files {
		name := f.Name()
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("read file: %v", err)
		}
		switch {
		case strings.Contains(name, "_okx_"):
			nameBySource["okx"] = name
			contentBySource["okx"] = string(data)
		case strings.Contains(name, "_traderepublic_"):
			nameBySource["traderepublic"] = name
			contentBySource["traderepublic"] = string(data)
		default:
			t.Fatalf("unexpected filename %q", name)
		}
	}

	if !strings.HasPrefix(nameBySource["okx"], "wealthfolio_import_okx_") {
		t.Fatalf("unexpected okx filename %q", nameBySource["okx"])
	}
	if !strings.Contains(contentBySource["okx"], "split-okx-1") {
		t.Fatalf("okx file missing okx row, got: %s", contentBySource["okx"])
	}
	if strings.Contains(contentBySource["okx"], "split-tr-1") {
		t.Fatalf("okx file must not contain traderepublic rows, got: %s", contentBySource["okx"])
	}
	if !strings.Contains(contentBySource["traderepublic"], "split-tr-1") {
		t.Fatalf("traderepublic file missing traderepublic row, got: %s", contentBySource["traderepublic"])
	}
	if strings.Contains(contentBySource["traderepublic"], "split-okx-1") {
		t.Fatalf("traderepublic file must not contain okx rows, got: %s", contentBySource["traderepublic"])
	}

	type exportRow struct {
		status        string
		destinationID string
	}
	rows := map[string]exportRow{}
	qrows, err := db.Query("SELECT t.external_id, e.status, COALESCE(e.destination_id, '') FROM exports e JOIN transactions t ON t.id = e.transaction_id WHERE e.destination=?", database.DestinationWealthfolioCSV)
	if err != nil {
		t.Fatalf("query exports: %v", err)
	}
	for qrows.Next() {
		var externalID string
		var r exportRow
		if err := qrows.Scan(&externalID, &r.status, &r.destinationID); err != nil {
			t.Fatalf("scan export row: %v", err)
		}
		rows[externalID] = r
	}
	qrows.Close()

	if rows["split-okx-1"].status != database.ExportStatusExported {
		t.Fatalf("expected EXPORTED okx row, got %q", rows["split-okx-1"].status)
	}
	if rows["split-okx-1"].destinationID != nameBySource["okx"] {
		t.Fatalf("expected destination_id %q for okx row, got %q", nameBySource["okx"], rows["split-okx-1"].destinationID)
	}
	if rows["split-tr-1"].status != database.ExportStatusExported {
		t.Fatalf("expected EXPORTED traderepublic row, got %q", rows["split-tr-1"].status)
	}
	if rows["split-tr-1"].destinationID != nameBySource["traderepublic"] {
		t.Fatalf("expected destination_id %q for traderepublic row, got %q", nameBySource["traderepublic"], rows["split-tr-1"].destinationID)
	}

	// A second export adds nothing.
	if err := exporter.Export(context.Background()); err != nil {
		t.Fatalf("second export: %v", err)
	}
	files, err = os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(files) != 2 {
		t.Fatalf("expected still 2 files after second export, got %d", len(files))
	}
}

func TestExporterFailureIsolationPerSource(t *testing.T) {
	db, err := database.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if err := database.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	now := time.Now().UnixMilli()
	qty, _ := decimal.NewFromString("1.5")
	price, _ := decimal.NewFromString("30000")
	amount, _ := decimal.NewFromString("45000")
	fee, _ := decimal.NewFromString("2.5")
	if _, err := database.InsertTransaction(db, models.Transaction{
		Source: "okx", Account: "acc1", ExternalID: "iso-okx-1", Type: models.TxTypeBuy,
		Asset: "BTC", Quantity: qty, QuoteCurrency: "USD", Price: price, Amount: amount, Fee: fee,
		FeeCurrency: "USD", Timestamp: now, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("insert okx txn: %v", err)
	}
	if _, err := database.InsertTransaction(db, models.Transaction{
		Source: "traderepublic", Account: "acc2", ExternalID: "iso-tr-1", Type: models.TxTypeBuy,
		Asset: "AAPL", Quantity: qty, QuoteCurrency: "EUR", Price: price, Amount: amount, Fee: fee,
		FeeCurrency: "EUR", Timestamp: now, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("insert traderepublic txn: %v", err)
	}

	dir := t.TempDir()
	cfg := &config.Config{WealthfolioExportDir: dir}
	exporter := New(db, cfg)

	origCreateFile := createFile
	t.Cleanup(func() { createFile = origCreateFile })
	createFile = func(path string) (*os.File, error) {
		if strings.Contains(path, "traderepublic") {
			return nil, errors.New("injected write failure")
		}
		return origCreateFile(path)
	}

	err = exporter.Export(context.Background())
	if err == nil {
		t.Fatalf("expected export to return error for failing source")
	}
	if !strings.Contains(err.Error(), "traderepublic") {
		t.Fatalf("expected error to name the failing source, got: %v", err)
	}

	// The okx source still exports, writes its file and marks its rows.
	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(files) != 1 || !strings.Contains(files[0].Name(), "_okx_") {
		t.Fatalf("expected only the okx file, got %d files", len(files))
	}

	var okxStatus string
	if err := db.QueryRow("SELECT status FROM exports e JOIN transactions t ON t.id = e.transaction_id WHERE t.external_id=?", "iso-okx-1").Scan(&okxStatus); err != nil {
		t.Fatalf("scan okx row: %v", err)
	}
	if okxStatus != database.ExportStatusExported {
		t.Fatalf("expected EXPORTED okx row, got %q", okxStatus)
	}
	var okxExportedAt int64
	if err := db.QueryRow("SELECT exported_at FROM transactions WHERE external_id=?", "iso-okx-1").Scan(&okxExportedAt); err != nil {
		t.Fatalf("scan okx exported_at: %v", err)
	}
	if okxExportedAt <= 0 {
		t.Fatalf("expected okx transaction to be marked exported")
	}

	// The traderepublic source is FAILED, left unexported and unwritten.
	var trStatus, trError string
	var trAttempts int
	if err := db.QueryRow("SELECT status, COALESCE(error, ''), attempts FROM exports e JOIN transactions t ON t.id = e.transaction_id WHERE t.external_id=?", "iso-tr-1").Scan(&trStatus, &trError, &trAttempts); err != nil {
		t.Fatalf("scan traderepublic row: %v", err)
	}
	if trStatus != database.ExportStatusFailed {
		t.Fatalf("expected FAILED traderepublic row, got %q", trStatus)
	}
	if trError == "" {
		t.Fatalf("expected error text on FAILED traderepublic row")
	}
	if trAttempts != 1 {
		t.Fatalf("expected attempts 1, got %d", trAttempts)
	}
	var trExportedAt sql.NullInt64
	if err := db.QueryRow("SELECT exported_at FROM transactions WHERE external_id=?", "iso-tr-1").Scan(&trExportedAt); err != nil {
		t.Fatalf("scan traderepublic exported_at: %v", err)
	}
	if trExportedAt.Valid {
		t.Fatalf("expected traderepublic exported_at to be unset, got %d", trExportedAt.Int64)
	}

	// Restore the seam: the next run exports only the failed source.
	createFile = origCreateFile
	if err := exporter.Export(context.Background()); err != nil {
		t.Fatalf("second export: %v", err)
	}

	files, err = os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(files) != 2 {
		t.Fatalf("expected 2 files after retry, got %d", len(files))
	}
	var trStatus2 string
	var trAttempts2 int
	var trDestinationID string
	if err := db.QueryRow("SELECT status, attempts, COALESCE(destination_id, '') FROM exports e JOIN transactions t ON t.id = e.transaction_id WHERE t.external_id=?", "iso-tr-1").Scan(&trStatus2, &trAttempts2, &trDestinationID); err != nil {
		t.Fatalf("scan traderepublic row: %v", err)
	}
	if trStatus2 != database.ExportStatusExported {
		t.Fatalf("expected EXPORTED traderepublic row after retry, got %q", trStatus2)
	}
	if trAttempts2 != 2 {
		t.Fatalf("expected attempts 2 after retry, got %d", trAttempts2)
	}
	if !strings.Contains(trDestinationID, "_traderepublic_") {
		t.Fatalf("expected destination_id to name the traderepublic file, got %q", trDestinationID)
	}

	// The already-exported okx row was not re-exported.
	var okxAttempts int
	if err := db.QueryRow("SELECT attempts FROM exports e JOIN transactions t ON t.id = e.transaction_id WHERE t.external_id=?", "iso-okx-1").Scan(&okxAttempts); err != nil {
		t.Fatalf("scan okx attempts: %v", err)
	}
	if okxAttempts != 1 {
		t.Fatalf("expected okx attempts to stay 1, got %d", okxAttempts)
	}
}

func TestExportSkipsCorruptTransactions(t *testing.T) {
	// A row whose stored decimal field is unparseable must be surfaced —
	// logged, FAILED in the exports table, summarized in the returned error —
	// and never silently exported as zero. Clean rows still export.
	db, err := database.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if err := database.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	qty := decimal.RequireFromString("1.5")
	price := decimal.RequireFromString("30000")
	amount := decimal.RequireFromString("45000")
	fee := decimal.RequireFromString("2.5")
	mk := func(externalID string) int64 {
		t.Helper()
		if _, err := database.InsertTransaction(db, models.Transaction{
			Source: "okx", Account: "account1", ExternalID: externalID, Type: models.TxTypeBuy,
			Asset: "BTC", Quantity: qty, QuoteCurrency: "USD", Price: price, Amount: amount,
			Fee: fee, FeeCurrency: "USD", Timestamp: 1753776000000, CreatedAt: 1753776000000, UpdatedAt: 1753776000000,
		}); err != nil {
			t.Fatalf("insert %s: %v", externalID, err)
		}
		var id int64
		if err := db.QueryRow("SELECT id FROM transactions WHERE external_id=?", externalID).Scan(&id); err != nil {
			t.Fatalf("scan id: %v", err)
		}
		return id
	}
	cleanID := mk("clean-txn")
	corruptID := mk("corrupt-txn")
	if _, err := db.Exec("UPDATE transactions SET amount='not-a-number' WHERE id=?", corruptID); err != nil {
		t.Fatalf("corrupt: %v", err)
	}

	dir := t.TempDir()
	cfg := &config.Config{WealthfolioExportDir: dir}
	exporter := New(db, cfg)

	err = exporter.Export(context.Background())
	if err == nil {
		t.Fatal("expected the skip summary to be returned as an error")
	}
	if !strings.Contains(err.Error(), "skipped") {
		t.Errorf("error should mention skipped transactions: %v", err)
	}

	// The clean transaction still exports; the corrupt one does not.
	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(files) != 1 {
		t.Fatalf("expected 1 file, got %d", len(files))
	}
	data, err := os.ReadFile(filepath.Join(dir, files[0].Name()))
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	if !strings.Contains(string(data), "clean-txn") {
		t.Error("CSV must contain the clean transaction")
	}
	if strings.Contains(string(data), "corrupt-txn") {
		t.Error("CSV must not contain the corrupt transaction")
	}

	// Clean row: marked exported. Corrupt row: FAILED with the field named,
	// exported_at untouched so it is retried after manual repair.
	var cleanExportedAt int64
	if err := db.QueryRow("SELECT exported_at FROM transactions WHERE id=?", cleanID).Scan(&cleanExportedAt); err != nil {
		t.Fatalf("scan clean exported_at: %v", err)
	}
	if cleanExportedAt == 0 {
		t.Error("clean transaction must be marked exported")
	}
	var corruptExportedAt int64
	if err := db.QueryRow("SELECT COALESCE(exported_at, 0) FROM transactions WHERE id=?", corruptID).Scan(&corruptExportedAt); err != nil {
		t.Fatalf("scan corrupt exported_at: %v", err)
	}
	if corruptExportedAt != 0 {
		t.Error("corrupt transaction must stay unexported")
	}
	var status, exportErr string
	if err := db.QueryRow("SELECT status, COALESCE(error, '') FROM exports WHERE transaction_id=?", corruptID).Scan(&status, &exportErr); err != nil {
		t.Fatalf("scan exports row: %v", err)
	}
	if status != database.ExportStatusFailed {
		t.Errorf("expected FAILED export row, got %q", status)
	}
	if !strings.Contains(exportErr, "amount") {
		t.Errorf("export row error should name the field: %q", exportErr)
	}
}

func TestExportRespectsPreCancelledContext(t *testing.T) {
	// A cancelled context must stop Export before any work: no CSV, no
	// export rows, transactions untouched.
	db, err := database.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if err := database.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if _, err := database.InsertTransaction(db, models.Transaction{
		Source: "okx", Account: "account1", ExternalID: "txn-1", Type: models.TxTypeBuy,
		Asset: "BTC", Quantity: decimal.RequireFromString("1"), QuoteCurrency: "USD",
		Price: decimal.RequireFromString("100"), Amount: decimal.RequireFromString("100"),
		FeeCurrency: "USD", Timestamp: 1753776000000,
	}); err != nil {
		t.Fatalf("insert: %v", err)
	}

	dir := t.TempDir()
	cfg := &config.Config{WealthfolioExportDir: dir}
	exporter := New(db, cfg)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := exporter.Export(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(files) != 0 {
		t.Errorf("expected no files, got %d", len(files))
	}
	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM exports").Scan(&count); err != nil {
		t.Fatalf("count exports: %v", err)
	}
	if count != 0 {
		t.Error("expected no export rows")
	}
	var exportedAt int64
	if err := db.QueryRow("SELECT COALESCE(exported_at, 0) FROM transactions").Scan(&exportedAt); err != nil {
		t.Fatalf("scan exported_at: %v", err)
	}
	if exportedAt != 0 {
		t.Error("transaction must stay unexported")
	}
}

func TestExportStopsBetweenSourcesOnCancel(t *testing.T) {
	// Three sources; the context is cancelled while the second source's CSV
	// is being written. The first source must be fully exported, the second
	// must leave no file and mark its rows FAILED, and the third must not be
	// touched at all (the between-sources check stops the loop).
	db, err := database.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if err := database.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	mk := func(source, externalID string) int64 {
		t.Helper()
		if _, err := database.InsertTransaction(db, models.Transaction{
			Source: source, Account: "account1", ExternalID: externalID, Type: models.TxTypeBuy,
			Asset: "BTC", Quantity: decimal.RequireFromString("1"), QuoteCurrency: "USD",
			Price: decimal.RequireFromString("100"), Amount: decimal.RequireFromString("100"),
			FeeCurrency: "USD", Timestamp: 1753776000000,
		}); err != nil {
			t.Fatalf("insert %s: %v", externalID, err)
		}
		var id int64
		if err := db.QueryRow("SELECT id FROM transactions WHERE external_id=?", externalID).Scan(&id); err != nil {
			t.Fatalf("scan id: %v", err)
		}
		return id
	}
	alphaID := mk("alpha", "alpha-txn")
	betaID := mk("beta", "beta-txn")
	gammaID := mk("gamma", "gamma-txn")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	oldCreate := createFile
	t.Cleanup(func() { createFile = oldCreate })
	createFile = func(path string) (*os.File, error) {
		if strings.Contains(path, "beta") {
			cancel() // cancel mid-write of the second source
		}
		return oldCreate(path)
	}

	dir := t.TempDir()
	cfg := &config.Config{WealthfolioExportDir: dir}
	exporter := New(db, cfg)

	err = exporter.Export(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	hasFile := func(needle string) bool {
		for _, f := range files {
			if strings.Contains(f.Name(), needle) {
				return true
			}
		}
		return false
	}
	if !hasFile("alpha") {
		t.Error("alpha's CSV must exist")
	}
	if hasFile("beta") {
		t.Error("beta's partial CSV must be removed")
	}
	if hasFile("gamma") {
		t.Error("gamma must not be exported")
	}

	assertState := func(txnID int64, wantExported bool, wantStatus string) {
		t.Helper()
		var exportedAt int64
		if err := db.QueryRow("SELECT COALESCE(exported_at, 0) FROM transactions WHERE id=?", txnID).Scan(&exportedAt); err != nil {
			t.Fatalf("scan exported_at: %v", err)
		}
		if (exportedAt != 0) != wantExported {
			t.Errorf("txn %d: exported_at=%d, want exported=%v", txnID, exportedAt, wantExported)
		}
		var status string
		err := db.QueryRow("SELECT status FROM exports WHERE transaction_id=?", txnID).Scan(&status)
		if wantStatus == "" {
			if err == nil {
				t.Errorf("txn %d: expected no export row, got %q", txnID, status)
			}
			return
		}
		if err != nil {
			t.Fatalf("scan exports row for %d: %v", txnID, err)
		}
		if status != wantStatus {
			t.Errorf("txn %d: export status %q, want %q", txnID, status, wantStatus)
		}
	}
	assertState(alphaID, true, database.ExportStatusExported)
	assertState(betaID, false, database.ExportStatusFailed)
	assertState(gammaID, false, "") // between-sources check: never touched
}
