package coinbase

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shopspring/decimal"

	"github.com/gyzzako/wealthfolio-sync/internal/connectors"
	"github.com/gyzzako/wealthfolio-sync/internal/database"
	"github.com/gyzzako/wealthfolio-sync/internal/models"
)

const (
	testKey        = "test-cb-key"
	testSecret     = "c2VjcmV0" // base64-encoded test secret (not real)
	testPassphrase = "test-cb-passphrase"
)

func setTestEnv(t *testing.T) {
	t.Helper()
	t.Setenv("COINBASE_API_KEY", testKey)
	t.Setenv("COINBASE_API_SECRET", testSecret)
	t.Setenv("COINBASE_API_PASSPHRASE", testPassphrase)
}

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

func newFastConnector(db *database.DB, baseURL string) *CoinbaseConnector {
	c := newWithBaseURL(db, baseURL, 0, false)
	c.client.MinInterval = 0
	c.client.MaxRetries = 0
	return c
}

func ledgerRecord(id, typ, amount, createdAt string, details map[string]string) map[string]interface{} {
	return map[string]interface{}{
		"id":         id,
		"amount":     amount,
		"balance":    "0.0000000000",
		"created_at": createdAt,
		"type":       typ,
		"details":    details,
	}
}

func TestName(t *testing.T) {
	c := newFastConnector(openTestDB(t), "http://unused.invalid")
	if c.Name() != "coinbase" {
		t.Fatalf("expected coinbase, got %s", c.Name())
	}
}

func TestSyncWithoutCredentialsReturnsError(t *testing.T) {
	os.Unsetenv("COINBASE_API_KEY")
	os.Unsetenv("COINBASE_API_SECRET")
	os.Unsetenv("COINBASE_API_PASSPHRASE")
	c := newFastConnector(openTestDB(t), "http://unused.invalid")
	_, err := c.Sync(context.Background(), connectors.SyncState{Source: "coinbase"})
	if err == nil {
		t.Fatal("expected error when credentials are missing")
	}
}

type keyCapture struct {
	key, sign, timestamp, passphrase, path string
}

func TestSigningIsCorrect(t *testing.T) {
	setTestEnv(t)

	var got keyCapture
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = keyCapture{
			key:        r.Header.Get("CB-ACCESS-KEY"),
			sign:       r.Header.Get("CB-ACCESS-SIGN"),
			timestamp:  r.Header.Get("CB-ACCESS-TIMESTAMP"),
			passphrase: r.Header.Get("CB-ACCESS-PASSPHRASE"),
			path:       r.URL.Path,
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`[]`))
	}))
	defer server.Close()

	c := newFastConnector(openTestDB(t), server.URL)
	c.now = func() time.Time {
		return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	}

	_, err := c.Sync(context.Background(), connectors.SyncState{Source: "coinbase"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}

	if got.timestamp == "" {
		t.Fatal("server never hit")
	}
	if got.key != testKey {
		t.Errorf("CB-ACCESS-KEY mismatch: %s", got.key)
	}
	if got.passphrase != testPassphrase {
		t.Errorf("CB-ACCESS-PASSPHRASE mismatch: %s", got.passphrase)
	}
	if _, err := strconv.Atoi(got.timestamp); err != nil {
		t.Fatalf("timestamp not an integer: %q", got.timestamp)
	}

	// Recompute expected signature: Base64(HMAC-SHA256(base64-decoded secret,
	// timestamp+"GET"+path)).
	raw, err := base64.StdEncoding.DecodeString(testSecret)
	if err != nil {
		t.Fatalf("decode test secret: %v", err)
	}
	h := hmac.New(sha256.New, raw)
	h.Write([]byte(got.timestamp + "GET" + got.path))
	expected := base64.StdEncoding.EncodeToString(h.Sum(nil))
	if got.sign != expected {
		t.Errorf("signature mismatch:\n got: %s\nwant: %s", got.sign, expected)
	}
}

func TestSyncSuccessNormalizesTransactions(t *testing.T) {
	setTestEnv(t)
	db := openTestDB(t)

	accounts := []map[string]interface{}{
		{"id": "acc-1", "currency": "USD", "balance": "100", "available": "100", "profile_id": "p-1", "trading_enabled": true},
	}
	ledger := []map[string]interface{}{
		ledgerRecord("le-1", "match", "-3.2200000000000000", "2026-01-02T03:00:00Z",
			map[string]string{
				"product_id": "BTC-USD",
				"side":       "buy",
				"size":       "0.50000000",
				"price":      "400.23000000",
				"trade_id":   "42",
			}),
		ledgerRecord("le-2", "fee", "-0.5000000000000000", "2026-01-02T03:05:00Z",
			map[string]string{"trade_id": "42"}),
		ledgerRecord("le-3", "transfer", "50.0000000000000000", "2026-01-02T03:10:00Z",
			map[string]string{"from": "acc-x", "to": "acc-y"}),
		ledgerRecord("le-4", "rebate", "0.1000000000000000", "2026-01-02T03:15:00Z",
			map[string]string{}),
	}
	transfers := []map[string]interface{}{
		{"id": "tr-1", "type": "deposit", "currency": "USD", "amount": "25.00000000", "created_at": "2026-01-02T03:20:00Z", "completed_at": "2026-01-02T03:20:05Z", "details": map[string]string{}},
		{"id": "tr-2", "type": "withdraw", "currency": "USD", "amount": "10.00000000", "created_at": "2026-01-02T03:30:00Z", "completed_at": "2026-01-02T03:30:05Z", "details": map[string]string{}},
	}

	server := newCoinbaseServer(t, accounts, ledger, transfers)
	defer server.Close()

	c := newFastConnector(db, server.URL)
	c.now = func() time.Time { return time.Date(2026, 1, 2, 3, 30, 0, 0, time.UTC) }

	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "coinbase"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if res.NewCount != 6 {
		t.Errorf("expected 6 new transactions, got %d (duplicates=%d errors=%d)", res.NewCount, res.Duplicates, res.Errors)
	}
	for _, typ := range []string{"BUY", "FEE", "TRANSFER", "REWARD", "DEPOSIT", "WITHDRAWAL"} {
		if res.ByType[typ] != 1 {
			t.Errorf("expected 1 %s transaction in breakdown, got %v", typ, res.ByType)
		}
	}

	rows, err := db.Query("SELECT external_id, type, asset FROM transactions WHERE source='coinbase' ORDER BY external_id")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var id, typ, asset string
		if err := rows.Scan(&id, &typ, &asset); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, fmt.Sprintf("%s:%s:%s", id, typ, asset))
	}

	want := map[string]bool{
		"le-1:BUY:BTC":        false,
		"le-2:FEE:USD":        false,
		"le-3:TRANSFER:USD":   false,
		"le-4:REWARD:USD":     false,
		"tr-1:DEPOSIT:USD":    false,
		"tr-2:WITHDRAWAL:USD": false,
	}
	for _, g := range got {
		for k := range want {
			if k == g {
				want[k] = true
			}
		}
	}
	for k, found := range want {
		if !found {
			t.Errorf("expected transaction %s, got: %v", k, got)
		}
	}
}

func TestSyncDryRunWritesNothing(t *testing.T) {
	setTestEnv(t)
	db := openTestDB(t)

	accounts := []map[string]interface{}{
		{"id": "acc-1", "currency": "USD", "balance": "100", "available": "100", "profile_id": "p-1", "trading_enabled": true},
	}
	ledger := []map[string]interface{}{
		ledgerRecord("le-1", "match", "-3.2200000000000000", "2026-01-02T03:00:00Z",
			map[string]string{"product_id": "BTC-USD", "side": "buy", "size": "0.50000000", "price": "400.23000000", "trade_id": "42"}),
	}
	transfers := []map[string]interface{}{
		{"id": "tr-1", "type": "deposit", "currency": "USD", "amount": "25.00000000", "created_at": "2026-01-02T03:20:00Z", "completed_at": "2026-01-02T03:20:05Z", "details": map[string]string{}},
	}

	server := newCoinbaseServer(t, accounts, ledger, transfers)
	defer server.Close()

	c := newWithBaseURL(db, server.URL, 0, true)
	c.now = func() time.Time { return time.Date(2026, 1, 2, 3, 30, 0, 0, time.UTC) }

	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "coinbase"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if res.NewCount != 2 {
		t.Errorf("expected 2 would-insert transactions, got %d (duplicates=%d errors=%d)", res.NewCount, res.Duplicates, res.Errors)
	}
	if res.ByType["BUY"] != 1 || res.ByType["DEPOSIT"] != 1 {
		t.Errorf("expected BUY=1 and DEPOSIT=1 in breakdown, got %v", res.ByType)
	}

	var txCount, syncStateCount int
	if err := db.QueryRow("SELECT COUNT(*) FROM transactions WHERE source='coinbase'").Scan(&txCount); err != nil {
		t.Fatalf("count: %v", err)
	}
	if txCount != 0 {
		t.Errorf("expected 0 transactions in db, got %d", txCount)
	}
	if err := db.QueryRow("SELECT COUNT(*) FROM sync_states WHERE source='coinbase'").Scan(&syncStateCount); err != nil {
		t.Fatalf("count sync states: %v", err)
	}
	if syncStateCount != 0 {
		t.Errorf("expected 0 sync_states rows in dry-run, got %d", syncStateCount)
	}
}

func TestSyncDedupsExistingEntries(t *testing.T) {
	setTestEnv(t)
	db := openTestDB(t)

	accounts := []map[string]interface{}{
		{"id": "acc-1", "currency": "USD", "balance": "100", "available": "100", "profile_id": "p-1", "trading_enabled": true},
	}
	ledger := []map[string]interface{}{
		ledgerRecord("le-1", "match", "-3.22", "2026-01-02T03:00:00Z",
			map[string]string{"product_id": "BTC-USD", "side": "buy", "size": "0.5", "price": "400.23"}),
	}

	server := newCoinbaseServer(t, accounts, ledger, []map[string]interface{}{})
	defer server.Close()

	c := newFastConnector(db, server.URL)
	ctx := context.Background()

	res1, err := c.Sync(ctx, connectors.SyncState{Source: "coinbase"})
	if err != nil {
		t.Fatalf("sync 1: %v", err)
	}
	if res1.NewCount != 1 {
		t.Fatalf("expected 1 new, got %d", res1.NewCount)
	}

	res2, err := c.Sync(ctx, connectors.SyncState{Source: "coinbase"})
	if err != nil {
		t.Fatalf("sync 2: %v", err)
	}
	if res2.NewCount != 0 || res2.Duplicates != 1 {
		t.Errorf("expected 0 new / 1 duplicate on re-run, got new=%d dup=%d", res2.NewCount, res2.Duplicates)
	}
}

func TestPerAccountFailureIsIsolated(t *testing.T) {
	setTestEnv(t)
	db := openTestDB(t)

	accounts := []map[string]interface{}{
		{"id": "acc-bad", "currency": "USD", "balance": "0", "available": "0", "profile_id": "p-1", "trading_enabled": true},
		{"id": "acc-good", "currency": "USD", "balance": "0", "available": "0", "profile_id": "p-1", "trading_enabled": true},
	}
	ledgerGood := []map[string]interface{}{
		ledgerRecord("le-ok", "match", "-6.44", "2026-01-02T03:00:00Z",
			map[string]string{"product_id": "BTC-USD", "side": "sell", "size": "0.5", "price": "400.23"}),
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/accounts":
			j, _ := json.Marshal(accounts)
			w.Write(j)
		case r.URL.Path == "/accounts/acc-bad/ledger":
			w.WriteHeader(http.StatusInternalServerError)
			w.Write([]byte(`{"message":"internal"}`))
		case r.URL.Path == "/accounts/acc-good/ledger":
			j, _ := json.Marshal(ledgerGood)
			w.Write(j)
		case r.URL.Path == "/accounts/acc-bad/transfers", r.URL.Path == "/accounts/acc-good/transfers":
			w.Write([]byte(`[]`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	c := newFastConnector(db, server.URL)
	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "coinbase"})
	if err == nil {
		t.Fatal("expected error to be returned when an account's ledger leg fails")
	}
	if !strings.Contains(err.Error(), "ledger(acc-bad)") {
		t.Errorf("expected error to name the failing leg(s), got: %v", err)
	}
	if res.NewCount != 1 {
		t.Errorf("expected 1 new transaction from the healthy account, got %d (errors=%d dup=%d)", res.NewCount, res.Errors, res.Duplicates)
	}
	if res.Errors == 0 {
		t.Error("expected errors to be recorded for the failing account")
	}
}

func TestLedgerPagination(t *testing.T) {
	setTestEnv(t)
	db := openTestDB(t)

	accounts := []map[string]interface{}{
		{"id": "acc-1", "currency": "USD", "balance": "0", "available": "0", "profile_id": "p-1", "trading_enabled": true},
	}
	page1 := makeLedgerEntries(100, "le-page1-")
	page2 := makeLedgerEntries(3, "le-page2-")

	var pageCalls int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/accounts":
			j, _ := json.Marshal(accounts)
			w.Write(j)
		case "/accounts/acc-1/ledger":
			atomic.AddInt32(&pageCalls, 1)
			if r.URL.Query().Get("after") == "" {
				j, _ := json.Marshal(page1)
				w.Write(j)
				return
			}
			j, _ := json.Marshal(page2)
			w.Write(j)
		case "/accounts/acc-1/transfers":
			w.Write([]byte(`[]`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	c := newFastConnector(db, server.URL)
	c.now = func() time.Time { return time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC) }

	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "coinbase"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if res.NewCount != 103 {
		t.Errorf("expected 103 new ledger transactions, got %d (errors=%d dup=%d)", res.NewCount, res.Errors, res.Duplicates)
	}
	if atomic.LoadInt32(&pageCalls) < 2 {
		t.Errorf("expected at least 2 ledger requests, got %d", pageCalls)
	}
}

func makeLedgerEntries(n int, prefix string) []map[string]interface{} {
	entries := make([]map[string]interface{}, 0, n)
	base := time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC).UnixMilli()
	for i := 0; i < n; i++ {
		ts := formatTime(time.UnixMilli(base - int64(i)*1000))
		entries = append(entries, ledgerRecord(fmt.Sprintf("%s%d", prefix, i), "match", "-1.0000000000000000", ts,
			map[string]string{"product_id": "BTC-USD", "side": "buy", "size": "0.5", "price": "400.23"}))
	}
	return entries
}

func formatTime(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05")
}

func newCoinbaseServer(t *testing.T, accounts, ledger, transfers []map[string]interface{}) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/accounts":
			j, _ := json.Marshal(accounts)
			w.Write(j)
		case "/accounts/acc-1/ledger":
			j, _ := json.Marshal(ledger)
			w.Write(j)
		case "/accounts/acc-1/transfers":
			j, _ := json.Marshal(transfers)
			w.Write(j)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
}

func TestNormalizeLedgerMatchEntry(t *testing.T) {
	acc := account{ID: "acc-1", Currency: "USD"}
	rec := ledgerEntry{ID: "le-1", Amount: "-3.22", Balance: "0", CreatedAt: "2026-01-02T03:00:00Z", Type: "match", Details: map[string]string{
		"product_id": "BTC-USD",
		"side":       "buy",
		"size":       "0.5",
		"price":      "400.23",
		"trade_id":   "42",
	}}
	txn, ok := normalizeLedgerEntry(rec, acc)
	if !ok {
		t.Fatal("expected normalization to succeed")
	}
	if txn.Type != models.TxTypeBuy {
		t.Errorf("expected BUY, got %s", txn.Type)
	}
	if txn.Asset != "BTC" {
		t.Errorf("expected asset BTC, got %s", txn.Asset)
	}
	if txn.QuoteCurrency != "USD" {
		t.Errorf("expected quote USD, got %s", txn.QuoteCurrency)
	}
	if !txn.Quantity.Equal(decimal.NewFromFloat(0.5)) {
		t.Errorf("expected quantity 0.5, got %s", txn.Quantity)
	}
	if !txn.Price.Equal(decimal.NewFromFloat(400.23)) {
		t.Errorf("expected price 400.23, got %s", txn.Price)
	}
	if txn.Metadata["trade_id"] != "42" {
		t.Errorf("expected trade_id in metadata, got %v", txn.Metadata)
	}
}

func TestNormalizeTransferEntry(t *testing.T) {
	acc := account{ID: "acc-1", Currency: "USD"}
	rec := transferEntry{ID: "tr-1", Type: "deposit", Currency: "USD", Amount: "25.0", CreatedAt: "2026-01-02T03:20:00Z", CompletedAt: "2026-01-02T03:20:05Z", Details: map[string]string{}}
	txn, ok := normalizeTransfer(rec, acc)
	if !ok {
		t.Fatal("expected normalization to succeed")
	}
	if txn.Type != models.TxTypeDeposit {
		t.Errorf("expected DEPOSIT, got %s", txn.Type)
	}
	if !txn.Quantity.Equal(decimal.NewFromFloat(25)) {
		t.Errorf("expected quantity 25, got %s", txn.Quantity)
	}
}

func TestDefaultBaseURLIsCoinbaseExchange(t *testing.T) {
	// Regression: the default must be the Coinbase Exchange API, not some
	// other provider's URL.
	if DefaultBaseURL != "https://api.exchange.coinbase.com" {
		t.Fatalf("DefaultBaseURL = %q, want https://api.exchange.coinbase.com", DefaultBaseURL)
	}
	// And New() must wire itself to that default when COINBASE_BASE_URL is unset.
	t.Setenv("COINBASE_BASE_URL", "")
	c := New(openTestDB(t), 0, false)
	if c.baseURL != DefaultBaseURL {
		t.Fatalf("New() baseURL = %q, want the documented Exchange default %q", c.baseURL, DefaultBaseURL)
	}
}

func TestSyncWindowUsesConfiguredInitialLookback(t *testing.T) {
	c := newWithBaseURL(openTestDB(t), "http://unused.invalid", 7*24*time.Hour, false)
	c.now = func() time.Time { return time.UnixMilli(1_700_000_000_000) }
	got := c.syncWindow(connectors.SyncState{Source: "coinbase"})
	want := time.UnixMilli(1_700_000_000_000).Add(-7 * 24 * time.Hour).UTC()
	if !got.Equal(want) {
		t.Fatalf("syncWindow with configured lookback = %v, want %v", got, want)
	}
}

func TestSyncWindowDefaultsLookbackWhenZero(t *testing.T) {
	c := newWithBaseURL(openTestDB(t), "http://unused.invalid", 0, false)
	c.now = func() time.Time { return time.UnixMilli(1_700_000_000_000) }
	got := c.syncWindow(connectors.SyncState{Source: "coinbase"})
	want := time.UnixMilli(1_700_000_000_000).Add(-DefaultLookback).UTC()
	if !got.Equal(want) {
		t.Fatalf("syncWindow with zero lookback = %v, want default %v", got, want)
	}
}

func makeTransferEntries(n int, prefix, createdAt string) []map[string]interface{} {
	entries := make([]map[string]interface{}, 0, n)
	for i := 0; i < n; i++ {
		entries = append(entries, map[string]interface{}{
			"id":           fmt.Sprintf("%s%d", prefix, i),
			"type":         "deposit",
			"currency":     "USD",
			"amount":       "25.0",
			"created_at":   createdAt,
			"completed_at": createdAt,
			"details":      map[string]string{},
		})
	}
	return entries
}

func TestTransfersStuckCursorFailsLoudly(t *testing.T) {
	// Regression: the transfers `after` cursor is built from the oldest
	// entry's creation date. When more transfers share that cursor value
	// than fit in one page, every page repeats: the old code spun to
	// maxPages and returned silently, losing the older records. The leg
	// must fail loudly so the error surfaces in /status and the sync state
	// does not advance.
	setTestEnv(t)
	db := openTestDB(t)

	accounts := []map[string]interface{}{
		{"id": "acc-1", "currency": "USD", "balance": "0", "available": "0", "profile_id": "p-1", "trading_enabled": true},
	}
	// 100 transfers on one creation date: the server always returns the same
	// full page, so the oldest entry never changes across pages.
	transfers := makeTransferEntries(100, "tr-stuck-", "2026-01-02T03:00:00Z")

	var pageCalls int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/accounts":
			j, _ := json.Marshal(accounts)
			w.Write(j)
		case "/accounts/acc-1/ledger":
			w.Write([]byte(`[]`))
		case "/accounts/acc-1/transfers":
			atomic.AddInt32(&pageCalls, 1)
			j, _ := json.Marshal(transfers)
			w.Write(j)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	c := newFastConnector(db, server.URL)
	c.now = func() time.Time { return time.Date(2026, 1, 2, 4, 0, 0, 0, time.UTC) }

	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "coinbase"})
	if err == nil {
		t.Fatal("expected a leg error when the transfers cursor cannot advance")
	}
	if !strings.Contains(err.Error(), "transfers(acc-1)") {
		t.Errorf("expected error to name the failing leg, got: %v", err)
	}
	if !strings.Contains(err.Error(), "stuck") {
		t.Errorf("expected error to mention the stuck cursor, got: %v", err)
	}
	if got := atomic.LoadInt32(&pageCalls); got != 2 {
		t.Errorf("expected pagination to stop after the repeated page (2 calls), got %d", got)
	}
	if res.NewCount != 100 {
		t.Errorf("expected the first page's 100 transactions, got %d (errors=%d dup=%d)", res.NewCount, res.Errors, res.Duplicates)
	}
	// A failed leg must not write sync state.
	if st, err := database.GetSyncState(db, "coinbase"); err == nil {
		t.Errorf("sync state must not be written after a failed leg, got %+v", st)
	}
}

// capWarnHandler records the "leg" attribute of every warning whose message
// mentions the pagination cap.
type capWarnHandler struct {
	mu   sync.Mutex
	legs map[string]bool
}

func (h *capWarnHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *capWarnHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Level == slog.LevelWarn && strings.Contains(r.Message, "pagination cap") {
		r.Attrs(func(a slog.Attr) bool {
			if a.Key == "leg" {
				h.mu.Lock()
				if h.legs == nil {
					h.legs = map[string]bool{}
				}
				h.legs[a.Value.String()] = true
				h.mu.Unlock()
			}
			return true
		})
	}
	return nil
}

func (h *capWarnHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *capWarnHandler) WithGroup(string) slog.Handler      { return h }

func captureCapWarns(t *testing.T) *capWarnHandler {
	t.Helper()
	h := &capWarnHandler{}
	old := slog.Default()
	slog.SetDefault(slog.New(h))
	t.Cleanup(func() { slog.SetDefault(old) })
	return h
}

func TestPaginationCapWarnsPerLeg(t *testing.T) {
	// Regression: exhausting maxPages silently truncated a leg while the sync
	// state advanced past the unfetched records. Every leg must warn.
	setTestEnv(t)
	h := captureCapWarns(t)

	now := time.Date(2026, 1, 2, 4, 0, 0, 0, time.UTC)
	accounts := []map[string]interface{}{
		{"id": "acc-1", "currency": "USD", "balance": "0", "available": "0", "profile_id": "p-1", "trading_enabled": true},
	}

	var transferPage int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/accounts":
			j, _ := json.Marshal(accounts)
			w.Write(j)
		case "/accounts/acc-1/ledger":
			// Same full page every time: the ledger leg spins to the cap.
			j, _ := json.Marshal(makeLedgerEntries(100, "cap-le-"))
			w.Write(j)
		case "/accounts/acc-1/transfers":
			// Advancing pages (unique IDs per page) so the stuck-cursor
			// detector stays quiet; the leg still exhausts the cap.
			n := atomic.AddInt32(&transferPage, 1)
			createdAt := now.Add(-time.Minute).Add(-time.Duration(n) * time.Hour).UTC().Format(time.RFC3339)
			j, _ := json.Marshal(makeTransferEntries(100, fmt.Sprintf("cap-tr-%d-", n), createdAt))
			w.Write(j)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	c := newFastConnector(openTestDB(t), server.URL)
	c.now = func() time.Time { return now }

	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "coinbase"})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if res.Errors != 0 {
		t.Errorf("Sync errors = %d, want 0 (fixtures must be valid)", res.Errors)
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	for _, leg := range []string{"ledger", "transfers"} {
		if !h.legs[leg] {
			t.Errorf("expected a pagination-cap warning for leg %q", leg)
		}
	}
}

// errLogCapture records the attributes of every error-level log record.
type errLogCapture struct {
	mu      sync.Mutex
	records []map[string]string
}

func (h *errLogCapture) Enabled(context.Context, slog.Level) bool { return true }

func (h *errLogCapture) Handle(_ context.Context, r slog.Record) error {
	if r.Level != slog.LevelError {
		return nil
	}
	rec := map[string]string{"message": r.Message}
	r.Attrs(func(a slog.Attr) bool {
		rec[a.Key] = a.Value.String()
		return true
	})
	h.mu.Lock()
	h.records = append(h.records, rec)
	h.mu.Unlock()
	return nil
}

func (h *errLogCapture) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *errLogCapture) WithGroup(string) slog.Handler      { return h }

func captureErrLogs(t *testing.T) *errLogCapture {
	t.Helper()
	h := &errLogCapture{}
	old := slog.Default()
	slog.SetDefault(slog.New(h))
	t.Cleanup(func() { slog.SetDefault(old) })
	return h
}

func TestNormalizeLedgerLogsInvalidMatchDetails(t *testing.T) {
	// Corrupt match details must be loud: size falls back to the entry
	// amount (existing behavior), price stays zero, and each bad field is
	// logged with leg, field, external id, and the raw value.
	h := captureErrLogs(t)

	txn, ok := normalizeLedgerEntry(ledgerEntry{
		ID:        "l1",
		CreatedAt: "2023-11-12T00:00:00Z",
		Amount:    "-0.5",
		Type:      "match",
		Details: map[string]string{
			"product_id": "BTC-USD",
			"side":       "buy",
			"size":       "oops",
			"price":      "worse",
		},
	}, account{ID: "acc1", Currency: "USD"})
	if !ok {
		t.Fatal("match entry must normalize")
	}
	if txn.Quantity.String() != "0.5" {
		t.Errorf("corrupt size must fall back to abs(amount), got %s", txn.Quantity)
	}
	if !txn.Price.IsZero() {
		t.Errorf("corrupt price must stay zero, got %s", txn.Price)
	}
	foundSize, foundPrice := false, false
	for _, rec := range h.records {
		if rec["leg"] == "ledger" && rec["external_id"] == "l1" {
			if rec["field"] == "size" && rec["value"] == "oops" {
				foundSize = true
			}
			if rec["field"] == "price" && rec["value"] == "worse" {
				foundPrice = true
			}
		}
	}
	if !foundSize {
		t.Errorf("expected an error log for corrupt size; got %v", h.records)
	}
	if !foundPrice {
		t.Errorf("expected an error log for corrupt price; got %v", h.records)
	}
}

func TestNormalizeLedgerMatchDetailsSilentWhenValid(t *testing.T) {
	h := captureErrLogs(t)
	txn, ok := normalizeLedgerEntry(ledgerEntry{
		ID: "l2", CreatedAt: "2023-11-12T00:00:00Z", Amount: "-0.5", Type: "match",
		Details: map[string]string{"product_id": "BTC-USD", "side": "buy", "size": "0.25", "price": "40000"},
	}, account{ID: "acc1", Currency: "USD"})
	if !ok {
		t.Fatal("match entry must normalize")
	}
	if txn.Quantity.String() != "0.25" || txn.Price.String() != "40000" {
		t.Errorf("valid details must parse, got qty=%s price=%s", txn.Quantity, txn.Price)
	}
	if len(h.records) != 0 {
		t.Errorf("expected no error logs, got %v", h.records)
	}
}
