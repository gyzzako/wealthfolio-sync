package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/shopspring/decimal"

	"github.com/gyzzako/wealthfolio-sync/internal/connectors"
	"github.com/gyzzako/wealthfolio-sync/internal/database"
	"github.com/gyzzako/wealthfolio-sync/internal/models"
)

type fakeSyncer struct {
	calls int
	ok    bool
}

func (f *fakeSyncer) SyncNow() bool {
	f.calls++
	return f.ok
}

func TestSyncEndpointStarts(t *testing.T) {
	fake := &fakeSyncer{ok: true}
	h := NewRouter(nil, fake, "")
	req := httptest.NewRequest(http.MethodPost, "/sync", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d (%s)", rec.Code, rec.Body.String())
	}
	if fake.calls != 1 {
		t.Fatalf("expected 1 SyncNow call, got %d", fake.calls)
	}
}

func TestSyncEndpointConflictWhenBusy(t *testing.T) {
	fake := &fakeSyncer{ok: false}
	h := NewRouter(nil, fake, "")
	req := httptest.NewRequest(http.MethodPost, "/sync", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409, got %d", rec.Code)
	}
	if fake.calls != 1 {
		t.Fatalf("expected 1 SyncNow call, got %d", fake.calls)
	}
}

func TestSyncEndpointRejectsOtherMethods(t *testing.T) {
	fake := &fakeSyncer{ok: true}
	h := NewRouter(nil, fake, "")
	req := httptest.NewRequest(http.MethodGet, "/sync", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rec.Code)
	}
	if fake.calls != 0 {
		t.Fatalf("expected no SyncNow call, got %d", fake.calls)
	}
}

// --- /status tests -----------------------------------------------------------

func TestStatusEndpointReturnsServiceHealth(t *testing.T) {
	db, err := database.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if err := database.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	now := time.Now().UnixMilli()

	// One source state with an error.
	if err := database.UpsertSyncState(db, connectors.SyncState{
		Source:        "okx",
		LastSync:      now,
		LastTimestamp: now - 1000,
		Cursor:        "",
		LastError:     "upstream 500",
	}); err != nil {
		t.Fatalf("upsert sync state: %v", err)
	}

	// One finished sync run.
	runID, err := database.CreateSyncRun(db, "okx", now)
	if err != nil {
		t.Fatalf("create sync run: %v", err)
	}
	if err := database.FinishSyncRun(db, runID, "SUCCESS", 3, 1, 0, "", now+5); err != nil {
		t.Fatalf("finish sync run: %v", err)
	}

	// Two transactions, one exported.
	for _, id := range []string{"tx-1", "tx-2"} {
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

	// One import file, processed.
	if _, err := db.Exec(`INSERT INTO import_files(source,path,filename,sha256,size,modified_at,processed_at,status,rows_total,rows_imported,rows_duplicate,rows_failed,error) VALUES('traderepublic','/tmp/f.csv','f.csv','hash1',100,0,?,'processed',10,5,5,0,'')`, now); err != nil {
		t.Fatalf("insert import file: %v", err)
	}

	fake := &fakeSyncer{ok: true}
	h := NewRouter(db, fake, "")
	req := httptest.NewRequest(http.MethodGet, "/status", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d (%s)", rec.Code, rec.Body.String())
	}
	var body struct {
		Sources []struct {
			Source    string  `json:"source"`
			LastSync  string  `json:"last_sync"`
			LastError *string `json:"last_error"`
		} `json:"sources"`
		Runs []struct {
			Source   string `json:"source"`
			Status   string `json:"status"`
			NewCount int    `json:"new_count"`
		} `json:"runs"`
		Transactions struct {
			Total    int `json:"total"`
			Exported int `json:"exported"`
			Pending  int `json:"pending"`
		} `json:"transactions"`
		ImportFiles struct {
			Total    int            `json:"total"`
			ByStatus map[string]int `json:"by_status"`
		} `json:"import_files"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode status body: %v (body=%s)", err, rec.Body.String())
	}

	if len(body.Sources) != 1 || body.Sources[0].Source != "okx" {
		t.Fatalf("expected one okx source entry, got %+v", body.Sources)
	}
	if body.Sources[0].LastError == nil || *body.Sources[0].LastError != "upstream 500" {
		t.Fatalf("expected last_error, got %+v", body.Sources[0].LastError)
	}
	if body.Sources[0].LastSync == "" {
		t.Fatalf("expected last_sync to be set, got %+v", body.Sources[0])
	}
	if len(body.Runs) != 1 || body.Runs[0].Status != "SUCCESS" || body.Runs[0].NewCount != 3 {
		t.Fatalf("expected one SUCCESS run with 3 new, got %+v", body.Runs)
	}
	if body.Transactions.Total != 2 || body.Transactions.Exported != 1 || body.Transactions.Pending != 1 {
		t.Fatalf("unexpected transaction counts: %+v", body.Transactions)
	}
	if body.ImportFiles.Total != 1 || body.ImportFiles.ByStatus["processed"] != 1 {
		t.Fatalf("unexpected import file counts: %+v", body.ImportFiles)
	}
}

func TestStatusEndpointEmptyDB(t *testing.T) {
	db, err := database.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if err := database.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	fake := &fakeSyncer{ok: true}
	h := NewRouter(db, fake, "")
	req := httptest.NewRequest(http.MethodGet, "/status", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d (%s)", rec.Code, rec.Body.String())
	}
	var body map[string]interface{}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode status body: %v", err)
	}
	if _, ok := body["time"]; !ok {
		t.Fatalf("expected time field, got %v", body)
	}
	if body["sources"] == nil {
		t.Fatalf("expected sources array, got %v", body["sources"])
	}
	tx := body["transactions"].(map[string]interface{})
	if tx["total"].(float64) != 0 {
		t.Fatalf("expected total 0, got %v", tx)
	}
}

func TestStatusEndpointNilDB(t *testing.T) {
	fake := &fakeSyncer{ok: true}
	h := NewRouter(nil, fake, "")
	req := httptest.NewRequest(http.MethodGet, "/status", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", rec.Code)
	}
}

func TestStatusEndpointRejectsOtherMethods(t *testing.T) {
	fake := &fakeSyncer{ok: true}
	h := NewRouter(nil, fake, "")
	req := httptest.NewRequest(http.MethodPost, "/status", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rec.Code)
	}
}

// --- /sync auth tests ----------------------------------------------------------

func TestSyncEndpointRejectsMissingTokenWhenConfigured(t *testing.T) {
	fake := &fakeSyncer{ok: true}
	h := NewRouter(nil, fake, "secret-token")
	req := httptest.NewRequest(http.MethodPost, "/sync", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d (%s)", rec.Code, rec.Body.String())
	}
	if fake.calls != 0 {
		t.Fatalf("expected no SyncNow call, got %d", fake.calls)
	}
}

func TestSyncEndpointRejectsWrongToken(t *testing.T) {
	fake := &fakeSyncer{ok: true}
	h := NewRouter(nil, fake, "secret-token")
	req := httptest.NewRequest(http.MethodPost, "/sync", nil)
	req.Header.Set("Authorization", "Bearer wrong-token")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d (%s)", rec.Code, rec.Body.String())
	}
	if fake.calls != 0 {
		t.Fatalf("expected no SyncNow call, got %d", fake.calls)
	}
}

func TestSyncEndpointAcceptsConfiguredToken(t *testing.T) {
	fake := &fakeSyncer{ok: true}
	h := NewRouter(nil, fake, "secret-token")
	req := httptest.NewRequest(http.MethodPost, "/sync", nil)
	req.Header.Set("Authorization", "Bearer secret-token")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d (%s)", rec.Code, rec.Body.String())
	}
	if fake.calls != 1 {
		t.Fatalf("expected 1 SyncNow call, got %d", fake.calls)
	}
}
