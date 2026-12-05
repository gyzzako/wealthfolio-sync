package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/shopspring/decimal"

	"github.com/gyzzako/wealthfolio-sync/internal/connectors"
	"github.com/gyzzako/wealthfolio-sync/internal/database"
	"github.com/gyzzako/wealthfolio-sync/internal/models"
)

// seedMetricsDB builds a small synthetic dataset: three sources (one per
// sync-run state), two transactions with one EXPORTED and one FAILED export
// row, and two import-file records. It returns the DB and the seed "now" in
// epoch ms so tests can assert exact gauge values.
func seedMetricsDB(t *testing.T) (*database.DB, int64) {
	t.Helper()
	db, err := database.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	if err := database.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	now := time.Now().UnixMilli()

	states := []connectors.SyncState{
		{Source: "okx", LastSync: now, LastTimestamp: now - 1000},
		{Source: "coinbase", LastSync: now - 50000, LastTimestamp: now - 60000},
		{Source: "traderepublic", LastSync: now - 90000, LastTimestamp: now - 95000},
	}
	for _, s := range states {
		if err := database.UpsertSyncState(db, s); err != nil {
			t.Fatalf("upsert sync state %s: %v", s.Source, err)
		}
	}

	// okx: finished SUCCESS run, 5 ms long.
	runID, err := database.CreateSyncRun(db, "okx", now)
	if err != nil {
		t.Fatalf("create okx run: %v", err)
	}
	if err := database.FinishSyncRun(db, runID, database.SyncRunStatusSuccess, 3, 1, 0, "", now+5); err != nil {
		t.Fatalf("finish okx run: %v", err)
	}
	// coinbase: finished FAILURE run, 7 ms long.
	runID, err = database.CreateSyncRun(db, "coinbase", now)
	if err != nil {
		t.Fatalf("create coinbase run: %v", err)
	}
	if err := database.FinishSyncRun(db, runID, database.SyncRunStatusFailure, 0, 0, 2, "boom", now+7); err != nil {
		t.Fatalf("finish coinbase run: %v", err)
	}
	// traderepublic: still RUNNING (finished_at stays NULL).
	if _, err := database.CreateSyncRun(db, "traderepublic", now); err != nil {
		t.Fatalf("create traderepublic run: %v", err)
	}

	// Two transactions, one marked exported.
	for _, id := range []string{"tx-m1", "tx-m2"} {
		ok, err := database.InsertTransaction(db, models.Transaction{
			Source:         "okx",
			Account:        "main",
			ExternalID:     id,
			Type:           models.TxTypeBuy,
			Asset:          "BTC",
			Quantity:       decimal.RequireFromString("0.001"),
			Amount:         decimal.RequireFromString("70"),
			AmountCurrency: "USD",
			Timestamp:      now,
		})
		if err != nil {
			t.Fatalf("insert tx %s: %v", id, err)
		}
		if !ok {
			t.Fatalf("expected insert for %s", id)
		}
	}
	txns, _, err := database.GetUnexportedTransactions(db)
	if err != nil {
		t.Fatalf("get unexported: %v", err)
	}
	if len(txns) != 2 {
		t.Fatalf("expected 2 unexported transactions, got %d", len(txns))
	}
	if err := database.MarkTransactionsExported(db, []int64{txns[0].ID}, now); err != nil {
		t.Fatalf("mark exported: %v", err)
	}

	// One EXPORTED and one FAILED export row.
	if _, err := db.Exec(`INSERT INTO exports(transaction_id, destination, status, attempts, last_attempt, exported_at, error, created_at, updated_at) VALUES(?, ?, ?, 1, ?, ?, '', ?, ?)`,
		txns[0].ID, database.DestinationWealthfolioCSV, database.ExportStatusExported, now+9, now+9, now, now+9); err != nil {
		t.Fatalf("insert exported export row: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO exports(transaction_id, destination, status, attempts, last_attempt, exported_at, error, created_at, updated_at) VALUES(?, ?, ?, 1, ?, NULL, ?, ?, ?)`,
		txns[1].ID, database.DestinationWealthfolioCSV, database.ExportStatusFailed, now+8, "write failed", now, now+8); err != nil {
		t.Fatalf("insert failed export row: %v", err)
	}

	// Two import files.
	if _, err := db.Exec(`INSERT INTO import_files(source,path,filename,sha256,size,modified_at,processed_at,status,rows_total,rows_imported,rows_duplicate,rows_failed,error) VALUES('traderepublic','/tmp/a.csv','a.csv','h1',100,0,?,'processed',10,5,5,0,'')`, now); err != nil {
		t.Fatalf("insert import file: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO import_files(source,path,filename,sha256,size,modified_at,processed_at,status,rows_total,rows_imported,rows_duplicate,rows_failed,error) VALUES('traderepublic','/tmp/b.csv','b.csv','h2',100,0,?,'partial',10,4,5,1,'bad row')`, now); err != nil {
		t.Fatalf("insert import file: %v", err)
	}

	return db, now
}

func hasLine(body, line string) bool {
	for _, l := range strings.Split(body, "\n") {
		if strings.TrimRight(l, "\r") == line {
			return true
		}
	}
	return false
}

func TestMetricsEndpointExposesServiceData(t *testing.T) {
	db, now := seedMetricsDB(t)
	h := NewRouter(db, &fakeSyncer{ok: true}, "")
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d (%s)", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Fatalf("expected text/plain content type, got %q", ct)
	}
	body := rec.Body.String()

	exportedAt := now + 9
	want := []string{
		"# TYPE wf_sync_last_timestamp_ms gauge",
		fmt.Sprintf(`wf_sync_last_timestamp_ms{source="okx"} %d`, now-1000),
		fmt.Sprintf(`wf_sync_last_timestamp_ms{source="coinbase"} %d`, now-60000),
		fmt.Sprintf(`wf_sync_last_timestamp_ms{source="traderepublic"} %d`, now-95000),
		"# TYPE wf_sync_last_run_duration_ms gauge",
		`wf_sync_last_run_duration_ms{source="okx"} 5`,
		`wf_sync_last_run_duration_ms{source="coinbase"} 7`,
		`wf_sync_last_run_duration_ms{source="traderepublic"} 0`,
		"# TYPE wf_sync_last_run_success gauge",
		`wf_sync_last_run_success{source="okx"} 1`,
		`wf_sync_last_run_success{source="coinbase"} 0`,
		`wf_sync_last_run_success{source="traderepublic"} 0`,
		"# TYPE wf_transactions gauge",
		"wf_transactions 2",
		"# TYPE wf_transactions_exported gauge",
		"wf_transactions_exported 1",
		"# TYPE wf_exports gauge",
		`wf_exports{status="EXPORTED"} 1`,
		`wf_exports{status="FAILED"} 1`,
		"# TYPE wf_last_export_timestamp_ms gauge",
		fmt.Sprintf("wf_last_export_timestamp_ms %d", exportedAt),
		"# TYPE wf_import_files gauge",
		`wf_import_files{status="processed"} 1`,
		`wf_import_files{status="partial"} 1`,
	}
	for _, line := range want {
		if !hasLine(body, line) {
			t.Errorf("missing line %q in:\n%s", line, body)
		}
	}

	// No export row is left in PENDING, so that series must be absent.
	if strings.Contains(body, `wf_exports{status="PENDING"}`) {
		t.Errorf("expected no PENDING export series, got:\n%s", body)
	}
}

func TestMetricsEndpointEmptyDB(t *testing.T) {
	db, err := database.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if err := database.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	h := NewRouter(db, &fakeSyncer{ok: true}, "")
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d (%s)", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !hasLine(body, "wf_transactions 0") {
		t.Errorf("expected wf_transactions 0, got:\n%s", body)
	}
	if !hasLine(body, "# TYPE wf_exports gauge") {
		t.Errorf("expected export family header, got:\n%s", body)
	}
	if strings.Contains(body, "wf_exports{") {
		t.Errorf("expected no export samples on empty DB, got:\n%s", body)
	}
	if strings.Contains(body, "wf_sync_last_timestamp_ms{") {
		t.Errorf("expected no sync-state samples on empty DB, got:\n%s", body)
	}
}

func TestMetricsEndpointNilDB(t *testing.T) {
	h := NewRouter(nil, &fakeSyncer{ok: true}, "")
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", rec.Code)
	}
}

func TestMetricsEndpointRejectsOtherMethods(t *testing.T) {
	h := NewRouter(nil, &fakeSyncer{ok: true}, "")
	req := httptest.NewRequest(http.MethodPost, "/metrics", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rec.Code)
	}
}
