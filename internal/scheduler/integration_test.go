package scheduler

// Integration tests: the full pipeline (source connector → normalize →
// SQLite → export) with mocked HTTP for OKX and temp-file Trade Republic
// imports, per spec section 30. The Wealthfolio destination is a local CSV
// exporter, so "Wealthfolio unavailable"/"HTTP 500" map to CSV-write
// failures (empty export directory, missing directory) rather than network
// errors — the export path never performs HTTP.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gyzzako/wealthfolio-sync/internal/config"
	"github.com/gyzzako/wealthfolio-sync/internal/connectors"
	"github.com/gyzzako/wealthfolio-sync/internal/connectors/okx"
	"github.com/gyzzako/wealthfolio-sync/internal/connectors/traderepublic"
	"github.com/gyzzako/wealthfolio-sync/internal/database"
	wealthfolioExporter "github.com/gyzzako/wealthfolio-sync/internal/exporters/wealthfolio"
)

const (
	integrationOKXBaseURLEnv = "OKX_BASE_URL"
)

func integrationConfig(dir string) *config.Config {
	return &config.Config{
		DataDir:              dir,
		SyncInterval:         time.Hour,
		WealthfolioExportDir: filepath.Join(dir, "exports"),
		InitialLookback:      time.Hour,
	}
}

func envelope(t *testing.T, data interface{}) string {
	t.Helper()
	raw, err := json.Marshal(data)
	if err != nil {
		t.Fatalf("marshal data: %v", err)
	}
	return fmt.Sprintf(`{"code":"0","msg":"","data":%s}`, raw)
}

func makeIntegrationFill(id, billId string, ts int64) map[string]interface{} {
	return map[string]interface{}{
		"side":     "buy",
		"fillSz":   "1.5",
		"fillPx":   "30000",
		"fillTime": strconv.FormatInt(ts, 10),
		"ts":       strconv.FormatInt(ts, 10),
		"fee":      "-1.5",
		"feeCcy":   "USDT",
		"billId":   billId,
		"tradeId":  "123456",
		"ordId":    "ord-" + billId,
		"instId":   "BTC-USDT",
		"subType":  "1",
		"execType": "T",
	}
}

// newOKXServer serves an OKX API mock whose fills are all within the lookback
// window of the given timestamps.
func newOKXServer(t *testing.T, fills []map[string]interface{}) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch strings.TrimSuffix(r.URL.Path, "/") {
		case "/api/v5/trade/fills-history":
			w.Write([]byte(envelope(t, fills)))
		default:
			w.Write([]byte(envelope(t, []interface{}{})))
		}
	}))
	t.Cleanup(server.Close)
	return server
}

func setupOKXEnv(t *testing.T, server *httptest.Server) {
	t.Helper()
	t.Setenv(integrationOKXBaseURLEnv, server.URL)
	t.Setenv("OKX_API_KEY", "integration-key")
	t.Setenv("OKX_API_SECRET", "integration-secret")
	t.Setenv("OKX_API_PASSPHRASE", "integration-passphrase")
}

func startSync(t *testing.T, sched *Scheduler) {
	t.Helper()
	if !sched.SyncNow() {
		t.Fatal("expected SyncNow to start")
	}
	sched.inFlight.Wait()
}

func countTransactions(t *testing.T, db *database.DB) int {
	t.Helper()
	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM transactions").Scan(&n); err != nil {
		t.Fatalf("count transactions: %v", err)
	}
	return n
}

func countExportsByStatus(t *testing.T, db *database.DB, status string) int {
	t.Helper()
	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM exports WHERE status=?", status).Scan(&n); err != nil {
		t.Fatalf("count exports %s: %v", status, err)
	}
	return n
}

func unexportedCount(t *testing.T, db *database.DB) int {
	t.Helper()
	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM transactions WHERE exported_at IS NULL OR exported_at = 0").Scan(&n); err != nil {
		t.Fatalf("count unexported: %v", err)
	}
	return n
}

func csvFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	var files []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".csv") {
			files = append(files, e.Name())
		}
	}
	return files
}

func newIntegrationDB(t *testing.T, path string) *database.DB {
	t.Helper()
	db, err := database.Open(path)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := database.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

// spec §30 test 1: first OKX sync — new transactions are exported.
func TestIntegrationFirstOKXSyncExports(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	now := time.Now().UnixMilli()
	fills := []map[string]interface{}{
		makeIntegrationFill("1", "bill-1", now-30*60*1000),
		makeIntegrationFill("2", "bill-2", now-10*60*1000),
	}
	server := newOKXServer(t, fills)
	setupOKXEnv(t, server)

	db := newIntegrationDB(t, ":memory:")
	dir := t.TempDir()
	cfg := integrationConfig(dir)

	sched := New(cfg, db, []connectors.Connector{okx.New(db, time.Hour, false)}, wealthfolioExporter.New(db, cfg), ctx)

	startSync(t, sched)

	if n := countTransactions(t, db); n != 2 {
		t.Errorf("expected 2 transactions, got %d", n)
	}
	if n := countExportsByStatus(t, db, database.ExportStatusExported); n != 2 {
		t.Errorf("expected 2 EXPORTED export rows, got %d", n)
	}
	if n := unexportedCount(t, db); n != 0 {
		t.Errorf("expected 0 unexported transactions, got %d", n)
	}
	files := csvFiles(t, cfg.WealthfolioExportDir)
	if len(files) != 1 {
		t.Errorf("expected 1 CSV file, got %v", files)
	}
}

// spec §30 test 2: running the sync again produces no duplicates.
func TestIntegrationSecondSyncProducesNoDuplicates(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	now := time.Now().UnixMilli()
	fills := []map[string]interface{}{
		makeIntegrationFill("1", "bill-1", now-30*60*1000),
		makeIntegrationFill("2", "bill-2", now-10*60*1000),
	}
	server := newOKXServer(t, fills)
	setupOKXEnv(t, server)

	db := newIntegrationDB(t, ":memory:")
	dir := t.TempDir()
	cfg := integrationConfig(dir)

	sched := New(cfg, db, []connectors.Connector{okx.New(db, time.Hour, false)}, wealthfolioExporter.New(db, cfg), ctx)

	startSync(t, sched)
	startSync(t, sched)

	if n := countTransactions(t, db); n != 2 {
		t.Errorf("expected 2 transactions after second run, got %d", n)
	}
	if n := countExportsByStatus(t, db, database.ExportStatusExported); n != 2 {
		t.Errorf("expected 2 EXPORTED export rows after second run, got %d", n)
	}
	if files := csvFiles(t, cfg.WealthfolioExportDir); len(files) != 1 {
		t.Errorf("expected 1 CSV file after second run, got %v", files)
	}
}

// spec §30 test 3: when the export destination is unavailable, transactions
// remain pending (unexported) and the export rows are marked FAILED.
func TestIntegrationExportFailureLeavesTransactionsPending(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	now := time.Now().UnixMilli()
	fills := []map[string]interface{}{
		makeIntegrationFill("1", "bill-1", now-30*60*1000),
		makeIntegrationFill("2", "bill-2", now-10*60*1000),
	}
	server := newOKXServer(t, fills)
	setupOKXEnv(t, server)

	db := newIntegrationDB(t, ":memory:")
	dir := t.TempDir()
	cfg := integrationConfig(dir)
	cfg.WealthfolioExportDir = "" // destination not configured

	sched := New(cfg, db, []connectors.Connector{okx.New(db, time.Hour, false)}, wealthfolioExporter.New(db, cfg), ctx)

	startSync(t, sched)

	if n := countTransactions(t, db); n != 2 {
		t.Errorf("expected 2 transactions, got %d", n)
	}
	if n := unexportedCount(t, db); n != 2 {
		t.Errorf("expected 2 still-pending transactions, got %d", n)
	}
	if n := countExportsByStatus(t, db, database.ExportStatusFailed); n != 2 {
		t.Errorf("expected 2 FAILED export rows, got %d", n)
	}
	if files := csvFiles(t, dir); len(files) != 0 {
		t.Errorf("expected no CSV files, got %v", files)
	}
}

// spec §30 test 4: a failed export is retried on the next run and succeeds
// once the destination is available again.
func TestIntegrationExportFailureRetriesLater(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	now := time.Now().UnixMilli()
	fills := []map[string]interface{}{
		makeIntegrationFill("1", "bill-1", now-30*60*1000),
		makeIntegrationFill("2", "bill-2", now-10*60*1000),
	}
	server := newOKXServer(t, fills)
	setupOKXEnv(t, server)

	db := newIntegrationDB(t, ":memory:")
	dir := t.TempDir()
	cfg := integrationConfig(dir)
	cfg.WealthfolioExportDir = "" // destination unavailable

	sched := New(cfg, db, []connectors.Connector{okx.New(db, time.Hour, false)}, wealthfolioExporter.New(db, cfg), ctx)

	startSync(t, sched)
	if n := countExportsByStatus(t, db, database.ExportStatusFailed); n != 2 {
		t.Fatalf("expected 2 FAILED export rows before recovery, got %d", n)
	}

	cfg.WealthfolioExportDir = filepath.Join(dir, "exports") // destination recovered
	startSync(t, sched)

	if n := countExportsByStatus(t, db, database.ExportStatusExported); n != 2 {
		t.Errorf("expected 2 EXPORTED export rows after retry, got %d", n)
	}
	if n := unexportedCount(t, db); n != 0 {
		t.Errorf("expected 0 unexported transactions after retry, got %d", n)
	}
}

// spec §30 test 5: restarting the application (new connectors + exporter over
// the same database file) does not duplicate exports or transactions.
func TestIntegrationRestartProducesNoDuplicates(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	now := time.Now().UnixMilli()
	fills := []map[string]interface{}{
		makeIntegrationFill("1", "bill-1", now-30*60*1000),
		makeIntegrationFill("2", "bill-2", now-10*60*1000),
	}
	server := newOKXServer(t, fills)
	setupOKXEnv(t, server)

	dir := t.TempDir()
	dbPath := filepath.Join(dir, "test.db")
	cfg := integrationConfig(dir)

	// First process lifetime.
	db1 := newIntegrationDB(t, dbPath)
	sched1 := New(cfg, db1, []connectors.Connector{okx.New(db1, time.Hour, false)}, wealthfolioExporter.New(db1, cfg), ctx)
	startSync(t, sched1)

	// Shut down and restart against the same database file.
	if err := db1.Close(); err != nil {
		t.Fatalf("close first db: %v", err)
	}
	db2, err := database.Open(dbPath)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	t.Cleanup(func() { db2.Close() })
	sched2 := New(cfg, db2, []connectors.Connector{okx.New(db2, time.Hour, false)}, wealthfolioExporter.New(db2, cfg), ctx)
	startSync(t, sched2)

	if n := countTransactions(t, db2); n != 2 {
		t.Errorf("expected 2 transactions after restart, got %d", n)
	}
	if n := countExportsByStatus(t, db2, database.ExportStatusExported); n != 2 {
		t.Errorf("expected 2 EXPORTED export rows after restart, got %d", n)
	}
	if files := csvFiles(t, cfg.WealthfolioExportDir); len(files) != 1 {
		t.Errorf("expected 1 CSV file after restart, got %v", files)
	}
}

const integrationValidCSV = `datetime,type,asset_class,symbol,shares,price,amount,fee,tax,currency,transaction_id
2026-01-02T03:00:00Z,BUY,stocks,AAPL,10,150.00,1500.00,1.50,0,USD,txn-001
2026-01-03T03:00:00Z,SELL,stocks,AAPL,5,155.00,775.00,0.75,,USD,txn-002
`

func writeTRFile(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
		t.Fatalf("write csv: %v", err)
	}
}

// spec §30 test 6: a Trade Republic file import inserts transactions.
func TestIntegrationTradeRepublicImportInserts(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dir := t.TempDir()
	importDir := filepath.Join(dir, "import")
	if err := os.MkdirAll(importDir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TRADE_REPUBLIC_IMPORT_DIR", importDir)
	writeTRFile(t, importDir, "transactions.csv", integrationValidCSV)

	db := newIntegrationDB(t, ":memory:")
	cfg := integrationConfig(dir)
	sched := New(cfg, db, []connectors.Connector{traderepublic.New(db, false)}, wealthfolioExporter.New(db, cfg), ctx)

	startSync(t, sched)

	if n := countTransactions(t, db); n != 2 {
		t.Errorf("expected 2 transactions, got %d", n)
	}
	if n := countExportsByStatus(t, db, database.ExportStatusExported); n != 2 {
		t.Errorf("expected 2 EXPORTED export rows, got %d", n)
	}
}

// spec §30 test 7: re-importing the same file adds zero new transactions.
func TestIntegrationTradeRepublicReimportIsNoOp(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dir := t.TempDir()
	importDir := filepath.Join(dir, "import")
	if err := os.MkdirAll(importDir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TRADE_REPUBLIC_IMPORT_DIR", importDir)
	writeTRFile(t, importDir, "transactions.csv", integrationValidCSV)

	db := newIntegrationDB(t, ":memory:")
	cfg := integrationConfig(dir)
	sched := New(cfg, db, []connectors.Connector{traderepublic.New(db, false)}, wealthfolioExporter.New(db, cfg), ctx)

	startSync(t, sched)
	startSync(t, sched)

	if n := countTransactions(t, db); n != 2 {
		t.Errorf("expected 2 transactions after re-import, got %d", n)
	}
}

// spec §30 test 8: a different file holding the same transactions is detected
// as duplicates (different sha256, same transaction identity).
func TestIntegrationTradeRepublicDifferentFileSameTransactions(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dir := t.TempDir()
	importDir := filepath.Join(dir, "import")
	if err := os.MkdirAll(importDir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TRADE_REPUBLIC_IMPORT_DIR", importDir)
	writeTRFile(t, importDir, "file-a.csv", integrationValidCSV)

	db := newIntegrationDB(t, ":memory:")
	cfg := integrationConfig(dir)
	sched := New(cfg, db, []connectors.Connector{traderepublic.New(db, false)}, wealthfolioExporter.New(db, cfg), ctx)

	startSync(t, sched)

	// Different file (different sha256) with the same two transactions, an
	// extra column, and a different filename.
	fileB := `datetime,type,asset_class,symbol,shares,price,amount,fee,tax,currency,transaction_id,file_reference
2026-01-02T03:00:00Z,BUY,stocks,AAPL,10,150.00,1500.00,1.50,0,USD,txn-001,reference-b
2026-01-03T03:00:00Z,SELL,stocks,AAPL,5,155.00,775.00,0.75,,USD,txn-002,reference-b
`
	writeTRFile(t, importDir, "file-b.csv", fileB)

	startSync(t, sched)

	if n := countTransactions(t, db); n != 2 {
		t.Errorf("expected 2 transactions after re-import of same transactions, got %d", n)
	}
	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM import_files").Scan(&n); err != nil {
		t.Fatalf("count import_files: %v", err)
	}
	if n != 2 {
		t.Errorf("expected 2 import_files rows (file-a and file-b), got %d", n)
	}
	files := csvFiles(t, cfg.WealthfolioExportDir)
	if len(files) != 1 {
		t.Errorf("expected 1 CSV file, got %v", files)
	}
}

// spec §30 test 9: one malformed row is recorded as an error while the valid
// rows are imported.
func TestIntegrationTradeRepublicMalformedRow(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dir := t.TempDir()
	importDir := filepath.Join(dir, "import")
	if err := os.MkdirAll(importDir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TRADE_REPUBLIC_IMPORT_DIR", importDir)

	malformedCSV := `datetime,type,asset_class,symbol,shares,price,amount,fee,tax,currency,transaction_id
2026-01-02T03:00:00Z,BUY,stocks,AAPL,10,150.00,1500.00,1.50,0,USD,txn-001
2026-01-03T03:00:00Z,SELL,stocks,AAPL,5,155.00,775.00,0.75,,USD,txn-002
not-a-date,BUY,stocks,AAPL,1,1.00,1.00,0,,USD,txn-003
`
	writeTRFile(t, importDir, "transactions.csv", malformedCSV)

	db := newIntegrationDB(t, ":memory:")
	cfg := integrationConfig(dir)
	sched := New(cfg, db, []connectors.Connector{traderepublic.New(db, false)}, wealthfolioExporter.New(db, cfg), ctx)

	startSync(t, sched)

	if n := countTransactions(t, db); n != 2 {
		t.Errorf("expected 2 valid transactions, got %d", n)
	}
	var status string
	if err := db.QueryRow("SELECT status FROM import_files").Scan(&status); err != nil {
		t.Fatalf("read import_files status: %v", err)
	}
	if status != "partial" {
		t.Errorf("expected import_files status partial, got %s", status)
	}
}
