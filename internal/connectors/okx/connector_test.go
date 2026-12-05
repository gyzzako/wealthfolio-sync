package okx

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
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/example/wealthfolio-sync/internal/connectors"
	"github.com/example/wealthfolio-sync/internal/database"
)

const (
	testKey        = "test-okx-key"
	testSecret     = "test-okx-secret"
	testPassphrase = "test-okx-passphrase"
)

func setTestEnv(t *testing.T) {
	t.Helper()
	t.Setenv("OKX_API_KEY", testKey)
	t.Setenv("OKX_API_SECRET", testSecret)
	t.Setenv("OKX_API_PASSPHRASE", testPassphrase)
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

func newFastConnector(db *database.DB, baseURL string) *OkxConnector {
	c := newWithBaseURL(db, baseURL, 0, false)
	// Disable rate limiting and retries in tests so the suite is fast.
	c.fills.MinInterval = 0
	c.deposits.MinInterval = 0
	c.withdraw.MinInterval = 0
	c.bills.MinInterval = 0
	c.archive.MinInterval = 0
	c.fills.MaxRetries = 0
	c.deposits.MaxRetries = 0
	c.withdraw.MaxRetries = 0
	c.bills.MaxRetries = 0
	c.archive.MaxRetries = 0
	return c
}

func envelope(t *testing.T, data interface{}) string {
	t.Helper()
	raw, err := json.Marshal(data)
	if err != nil {
		t.Fatalf("marshal data: %v", err)
	}
	return fmt.Sprintf(`{"code":"0","msg":"","data":%s}`, raw)
}

func makeFill(id, billId string, ts int64) map[string]interface{} {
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

func makeFills(n int, prefix string, baseTS int64) []map[string]interface{} {
	fills := make([]map[string]interface{}, 0, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("%s%d", prefix, i)
		fills = append(fills, makeFill(id, id, baseTS+int64(i)*1000))
	}
	return fills
}

func TestName(t *testing.T) {
	c := newFastConnector(openTestDB(t), "http://unused.invalid")
	if c.Name() != "okx" {
		t.Fatalf("expected name okx, got %s", c.Name())
	}
}

func TestSyncWithoutCredentialsReturnsError(t *testing.T) {
	os.Unsetenv("OKX_API_KEY")
	os.Unsetenv("OKX_API_SECRET")
	os.Unsetenv("OKX_API_PASSPHRASE")
	c := newFastConnector(openTestDB(t), "http://unused.invalid")
	_, err := c.Sync(context.Background(), connectors.SyncState{Source: "okx"})
	if err == nil {
		t.Fatal("expected error when credentials are missing")
	}
}

type tsCapture struct {
	key, sign, timestamp, passphrase, path string
}

func TestSigningIsCorrect(t *testing.T) {
	setTestEnv(t)

	var got tsCapture
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = tsCapture{
			key:        r.Header.Get("OK-ACCESS-KEY"),
			sign:       r.Header.Get("OK-ACCESS-SIGN"),
			timestamp:  r.Header.Get("OK-ACCESS-TIMESTAMP"),
			passphrase: r.Header.Get("OK-ACCESS-PASSPHRASE"),
			path:       r.URL.Path + "?" + r.URL.RawQuery,
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(envelope(t, []interface{}{})))
	}))
	defer server.Close()

	c := newFastConnector(openTestDB(t), server.URL)
	c.now = func() time.Time {
		return time.Date(2026, 1, 2, 3, 4, 5, 678000000, time.UTC)
	}

	_, err := c.Sync(context.Background(), connectors.SyncState{Source: "okx"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}

	if got.timestamp == "" {
		t.Fatal("server never hit")
	}
	if got.key != testKey {
		t.Errorf("OK-ACCESS-KEY mismatch: %s", got.key)
	}
	if got.passphrase != testPassphrase {
		t.Errorf("OK-ACCESS-PASSPHRASE mismatch: %s", got.passphrase)
	}
	if _, err := time.Parse("2006-01-02T15:04:05.000Z07:00", got.timestamp); err != nil {
		t.Fatalf("timestamp format wrong: %q (%v)", got.timestamp, err)
	}

	// Recompute the expected signature over the exact path+query the server got.
	h := hmac.New(sha256.New, []byte(testSecret))
	h.Write([]byte(got.timestamp + "GET" + got.path + ""))
	expected := base64.StdEncoding.EncodeToString(h.Sum(nil))
	if got.sign != expected {
		t.Errorf("signature mismatch:\n got: %s\nwant: %s", got.sign, expected)
	}
}

func TestRequestPathIncludesQuery(t *testing.T) {
	q := url.Values{}
	q.Set("instType", "SPOT")
	q.Set("limit", "100")
	q.Set("begin", "123")
	full := requestPath("/api/v5/trade/fills-history", q)
	if !strings.HasPrefix(full, "/api/v5/trade/fills-history?") {
		t.Fatalf("unexpected request path: %s", full)
	}
	if !strings.Contains(full, "instType=SPOT") || !strings.Contains(full, "begin=123") {
		t.Fatalf("query missing from request path: %s", full)
	}
}

func TestSyncDryRunWritesNothing(t *testing.T) {
	setTestEnv(t)
	db := openTestDB(t)

	fills := []map[string]interface{}{
		makeFill("1", "bill-1", 1767225600000),
		makeFill("2", "bill-2", 1767225601000),
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch strings.TrimSuffix(r.URL.Path, "/") {
		case "/api/v5/trade/fills-history":
			w.Write([]byte(envelope(t, fills)))
		default:
			w.Write([]byte(envelope(t, []interface{}{})))
		}
	}))
	defer server.Close()

	c := newWithBaseURL(db, server.URL, 0, true)
	c.now = func() time.Time { return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC) }

	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "okx"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if res.NewCount != 2 {
		t.Errorf("expected 2 would-insert transactions, got %d (duplicates=%d errors=%d)", res.NewCount, res.Duplicates, res.Errors)
	}
	if res.ByType["BUY"] != 2 {
		t.Errorf("expected 2 BUY transactions in breakdown, got %v", res.ByType)
	}

	var txCount, syncStateCount int
	if err := db.QueryRow("SELECT COUNT(*) FROM transactions WHERE source='okx'").Scan(&txCount); err != nil {
		t.Fatalf("count: %v", err)
	}
	if txCount != 0 {
		t.Errorf("expected 0 transactions in db, got %d", txCount)
	}
	if err := db.QueryRow("SELECT COUNT(*) FROM sync_states WHERE source='okx'").Scan(&syncStateCount); err != nil {
		t.Fatalf("count sync states: %v", err)
	}
	if syncStateCount != 0 {
		t.Errorf("expected 0 sync_states rows in dry-run, got %d", syncStateCount)
	}
}

func TestSyncInsertsFills(t *testing.T) {
	setTestEnv(t)
	db := openTestDB(t)

	fills := []map[string]interface{}{
		makeFill("1", "bill-1", 1767225600000),
		makeFill("2", "bill-2", 1767225601000),
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch strings.TrimSuffix(r.URL.Path, "/") {
		case "/api/v5/trade/fills-history":
			w.Write([]byte(envelope(t, fills)))
		default:
			w.Write([]byte(envelope(t, []interface{}{})))
		}
	}))
	defer server.Close()

	c := newFastConnector(db, server.URL)
	c.now = func() time.Time { return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC) }

	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "okx"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if res.NewCount != 2 {
		t.Errorf("expected 2 new transactions, got %d (duplicates=%d errors=%d)", res.NewCount, res.Duplicates, res.Errors)
	}
	if res.ByType["BUY"] != 2 {
		t.Errorf("expected 2 BUY transactions in breakdown, got %v", res.ByType)
	}

	var count int
	err = db.QueryRow("SELECT COUNT(*) FROM transactions WHERE source='okx'").Scan(&count)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 2 {
		t.Errorf("expected 2 rows in db, got %d", count)
	}
}

func TestSyncDedupsExistingFills(t *testing.T) {
	setTestEnv(t)
	db := openTestDB(t)

	fills := []map[string]interface{}{
		makeFill("1", "bill-1", 1767225600000),
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch strings.TrimSuffix(r.URL.Path, "/") {
		case "/api/v5/trade/fills-history":
			w.Write([]byte(envelope(t, fills)))
		default:
			w.Write([]byte(envelope(t, []interface{}{})))
		}
	}))
	defer server.Close()

	c := newFastConnector(db, server.URL)
	ctx := context.Background()
	state := connectors.SyncState{Source: "okx"}

	res1, err := c.Sync(ctx, state)
	if err != nil {
		t.Fatalf("sync 1: %v", err)
	}
	if res1.NewCount != 1 {
		t.Fatalf("expected 1 new, got %d", res1.NewCount)
	}

	res2, err := c.Sync(ctx, state)
	if err != nil {
		t.Fatalf("sync 2: %v", err)
	}
	if res2.NewCount != 0 {
		t.Errorf("expected 0 new on re-run, got %d", res2.NewCount)
	}
	if res2.Duplicates != 1 {
		t.Errorf("expected 1 duplicate on re-run, got %d", res2.Duplicates)
	}
}

func TestPaginationWalksAllPages(t *testing.T) {
	setTestEnv(t)
	db := openTestDB(t)

	var found int32
	fillsPage1 := makeFills(100, "bill-page1-", 1767225600000)
	fillsPage2 := makeFills(3, "bill-page2-", 1767225601000)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch strings.TrimSuffix(r.URL.Path, "/") {
		case "/api/v5/trade/fills-history":
			after := r.URL.Query().Get("after")
			atomic.AddInt32(&found, 1)
			if after == "" {
				w.Write([]byte(envelope(t, fillsPage1)))
				return
			}
			w.Write([]byte(envelope(t, fillsPage2)))
		default:
			w.Write([]byte(envelope(t, []interface{}{})))
		}
	}))
	defer server.Close()

	c := newFastConnector(db, server.URL)
	c.now = func() time.Time { return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC) }

	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "okx"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if res.NewCount != 103 {
		t.Errorf("expected 103 new transactions, got %d (duplicates=%d errors=%d)", res.NewCount, res.Duplicates, res.Errors)
	}
	if atomic.LoadInt32(&found) < 2 {
		t.Errorf("expected at least 2 fills requests, got %d", found)
	}
}

func TestMalformedFillsResponseIsRecordedAsError(t *testing.T) {
	setTestEnv(t)
	db := openTestDB(t)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch strings.TrimSuffix(r.URL.Path, "/") {
		case "/api/v5/trade/fills-history":
			w.Write([]byte(`{"code":"500","msg":"Internal error","data":null}`))
		default:
			w.Write([]byte(envelope(t, []interface{}{})))
		}
	}))
	defer server.Close()

	c := newFastConnector(db, server.URL)
	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "okx"})
	if err == nil {
		t.Fatal("expected error to be returned when the fills leg fails")
	}
	if !strings.Contains(err.Error(), "fills") {
		t.Errorf("expected error to name the failing leg (fills), got: %v", err)
	}
	if res.Errors == 0 {
		t.Error("expected errors to be recorded for the malformed fills response")
	}
}

func TestAuthFailureIsReturnedAsError(t *testing.T) {
	setTestEnv(t)
	db := openTestDB(t)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		w.Write([]byte(`{"code":"50111","msg":"Invalid signature"}`))
	}))
	defer server.Close()

	c := newFastConnector(db, server.URL)
	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "okx"})
	if err == nil {
		t.Fatal("expected error to be returned when every leg fails with auth failure")
	}
	if !strings.Contains(err.Error(), "fills") || !strings.Contains(err.Error(), "bills") {
		t.Errorf("expected error to name the failing legs, got: %v", err)
	}
	if res.Errors == 0 {
		t.Error("expected errors to be recorded for auth failure")
	}
}

func TestSyncWindowUsesConfiguredInitialLookback(t *testing.T) {
	c := newWithBaseURL(openTestDB(t), "http://unused.invalid", 7*24*time.Hour, false)
	c.now = func() time.Time { return time.UnixMilli(1_700_000_000_000) }
	got := c.syncWindow(connectors.SyncState{Source: "okx"})
	want := int64(1_700_000_000_000) - (7 * 24 * time.Hour).Milliseconds()
	if got != want {
		t.Fatalf("syncWindow with Configured lookback = %d, want %d", got, want)
	}
}

func TestSyncWindowDefaultsLookbackWhenZero(t *testing.T) {
	c := newWithBaseURL(openTestDB(t), "http://unused.invalid", 0, false)
	c.now = func() time.Time { return time.UnixMilli(1_700_000_000_000) }
	got := c.syncWindow(connectors.SyncState{Source: "okx"})
	want := int64(1_700_000_000_000) - DefaultLookback.Milliseconds()
	if got != want {
		t.Fatalf("syncWindow with zero lookback = %d, want default %d", got, want)
	}
}

func TestDefaultBaseURLIsOKXGlobal(t *testing.T) {
	// Regression: the default must be the OKX Global REST API. Per the bundled
	// OKX API reference (sites.json), openapi.okx.com is the paper-trading
	// endpoint and eea.okx.com is the EEA site with separate credentials;
	// global credentials fail auth against either.
	if DefaultBaseURL != "https://www.okx.com" {
		t.Fatalf("DefaultBaseURL = %q, want https://www.okx.com", DefaultBaseURL)
	}
	// And New() must wire itself to that default when OKX_BASE_URL is unset.
	t.Setenv("OKX_BASE_URL", "")
	setTestEnv(t)
	c := New(openTestDB(t), 0, false)
	if c.baseURL != DefaultBaseURL {
		t.Fatalf("New() baseURL = %q, want the documented Global default %q", c.baseURL, DefaultBaseURL)
	}
}

// syncWindowWithStaleState runs a full Sync against a server that records the
// `begin` query parameter per endpoint path, and returns the recorded values.
func syncWindowWithStaleState(t *testing.T, lastTimestamp int64) map[string]string {
	t.Helper()
	setTestEnv(t)
	beginByPath := map[string]string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		beginByPath[r.URL.Path] = r.URL.Query().Get("begin")
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, envelope(t, []interface{}{}))
	}))
	defer server.Close()

	c := newFastConnector(openTestDB(t), server.URL)
	c.now = func() time.Time { return time.UnixMilli(1_700_000_000_000) }

	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "okx", LastTimestamp: lastTimestamp})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if res.Errors != 0 {
		t.Fatalf("Sync errors = %d, want 0", res.Errors)
	}
	return beginByPath
}

func TestSyncClampsStaleWindowsToEndpointBounds(t *testing.T) {
	// Regression: a stale LastTimestamp (long downtime) used to send a begin
	// older than the endpoint's window — the bills endpoint only covers the
	// last 7 days and fills-history the last 3 months — so the leg failed,
	// the sync state never advanced, and the same stale begin repeated
	// forever. begin must be clamped into each endpoint's window.
	now := time.UnixMilli(1_700_000_000_000)
	got := syncWindowWithStaleState(t, now.Add(-120*24*time.Hour).UnixMilli())

	wantFills := now.Add(-90*24*time.Hour + time.Hour).UnixMilli()
	wantBills := now.Add(-7*24*time.Hour + time.Hour).UnixMilli()
	if want := strconv.FormatInt(wantFills, 10); got["/api/v5/trade/fills-history"] != want {
		t.Errorf("fills begin = %q, want clamped %q", got["/api/v5/trade/fills-history"], want)
	}
	if want := strconv.FormatInt(wantBills, 10); got["/api/v5/account/bills"] != want {
		t.Errorf("bills begin = %q, want clamped %q", got["/api/v5/account/bills"], want)
	}
}

func TestSyncDoesNotClampFreshWindows(t *testing.T) {
	// A recent LastTimestamp is already inside both windows; clamping must
	// only ever raise begin, never lower it.
	now := time.UnixMilli(1_700_000_000_000)
	got := syncWindowWithStaleState(t, now.Add(-time.Hour).UnixMilli())

	want := strconv.FormatInt(now.Add(-time.Hour-time.Minute*5).UnixMilli(), 10)
	for _, path := range []string{"/api/v5/trade/fills-history", "/api/v5/account/bills"} {
		if got[path] != want {
			t.Errorf("%s begin = %q, want unclamped %q", path, got[path], want)
		}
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

func makeDepositRecords(n int, prefix, ts string) []map[string]interface{} {
	recs := make([]map[string]interface{}, 0, n)
	for i := 0; i < n; i++ {
		recs = append(recs, map[string]interface{}{
			"depId": fmt.Sprintf("%s%d", prefix, i),
			"ts":    ts,
			"amt":   "1.5",
			"ccy":   "USDT",
			"state": "1",
			"type":  "0",
			"chain": "TRON",
			"txId":  fmt.Sprintf("tx-%s%d", prefix, i),
		})
	}
	return recs
}

func makeWithdrawalRecords(n int, prefix, ts string) []map[string]interface{} {
	recs := make([]map[string]interface{}, 0, n)
	for i := 0; i < n; i++ {
		recs = append(recs, map[string]interface{}{
			"wdId":   fmt.Sprintf("%s%d", prefix, i),
			"ts":     ts,
			"amt":    "2.5",
			"ccy":    "USDT",
			"fee":    "0.1",
			"feeCcy": "USDT",
			"state":  "1",
			"type":   "0",
			"chain":  "TRON",
			"txId":   fmt.Sprintf("tx-%s%d", prefix, i),
		})
	}
	return recs
}

func makeBillRecords(n int, prefix, ts string) []map[string]interface{} {
	recs := make([]map[string]interface{}, 0, n)
	for i := 0; i < n; i++ {
		recs = append(recs, map[string]interface{}{
			"billId":  fmt.Sprintf("%s%d", prefix, i),
			"ts":      ts,
			"sz":      "3.5",
			"ccy":     "USDT",
			"type":    "1",
			"subType": "1",
		})
	}
	return recs
}

func TestPaginationCapWarnsPerLeg(t *testing.T) {
	// Regression: exhausting maxPages silently truncated a leg while the sync
	// state advanced past the unfetched records. Every leg must warn.
	setTestEnv(t)
	h := captureCapWarns(t)

	now := time.UnixMilli(1_700_000_000_000)
	recent := strconv.FormatInt(now.Add(-time.Minute).UnixMilli(), 10)

	// Every endpoint serves full pages of valid records whose timestamps stay
	// inside the sync window, so all four legs run to the cap.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		var data interface{}
		switch r.URL.Path {
		case "/api/v5/trade/fills-history":
			data = makeFills(100, "cap-", now.Add(-time.Minute).UnixMilli())
		case "/api/v5/asset/deposit-history":
			data = makeDepositRecords(100, "cap-dep-", recent)
		case "/api/v5/asset/withdrawal-history":
			data = makeWithdrawalRecords(100, "cap-wd-", recent)
		case "/api/v5/account/bills":
			data = makeBillRecords(100, "cap-bill-", recent)
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}
		fmt.Fprint(w, envelope(t, data))
	}))
	defer server.Close()

	c := newFastConnector(openTestDB(t), server.URL)
	c.now = func() time.Time { return now }

	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "okx"})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if res.Errors != 0 {
		t.Errorf("Sync errors = %d, want 0 (fixtures must be valid)", res.Errors)
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	for _, leg := range []string{"fills", "deposits", "withdrawals", "bills"} {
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

// findErrLog reports whether any captured error log carries all of attrs.
func (h *errLogCapture) findErrLog(attrs map[string]string) bool {
	for _, rec := range h.records {
		match := true
		for k, v := range attrs {
			if rec[k] != v {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

func TestNormalizeLogsInvalidDecimalFields(t *testing.T) {
	// Corrupt optional decimal fields must not drop the transaction (sync
	// state advances past it and dedup blocks repair), but they must be
	// loud: zero value + one error log naming leg, field, external id, raw.
	h := captureErrLogs(t)

	fillTxn, ok := normalizeFill(fillRecord{
		BillId: "b1", FillTime: "1700000000000", FillSz: "1", FillPx: "100",
		Fee: "oops", SubType: "1",
	})
	if !ok || !fillTxn.Fee.IsZero() {
		t.Fatalf("fill: corrupt fee must zero the fee, got ok=%v fee=%s", ok, fillTxn.Fee)
	}

	wdTxn, ok := normalizeWithdrawal(withdrawalRecord{
		WdId: "w1", Ts: "1700000000000", Amt: "2", Ccy: "USDT", Fee: "bad",
	})
	if !ok || !wdTxn.Fee.IsZero() {
		t.Fatalf("withdrawal: corrupt fee must zero the fee, got ok=%v fee=%s", ok, wdTxn.Fee)
	}

	billTxn, ok := normalizeBill(billRecord{
		BillId: "bi1", Ts: "1700000000000", Ccy: "USDT", Type: "0",
		Sz: "garbage", Fee: "alsonot",
	})
	if !ok || !billTxn.Quantity.IsZero() || !billTxn.Fee.IsZero() {
		t.Fatalf("bill: corrupt sz/fee must zero both, got ok=%v sz=%s fee=%s", ok, billTxn.Quantity, billTxn.Fee)
	}

	want := []map[string]string{
		{"leg": "fills", "field": "fee", "external_id": "b1", "value": "oops"},
		{"leg": "withdrawals", "field": "fee", "external_id": "w1", "value": "bad"},
		{"leg": "bills", "field": "sz", "external_id": "bi1", "value": "garbage"},
		{"leg": "bills", "field": "fee", "external_id": "bi1", "value": "alsonot"},
	}
	if len(h.records) != len(want) {
		t.Fatalf("expected %d error logs, got %d: %v", len(want), len(h.records), h.records)
	}
	for _, attrs := range want {
		if !h.findErrLog(attrs) {
			t.Errorf("expected an error log with %v; got %v", attrs, h.records)
		}
	}
}

func TestNormalizeDecimalFieldsStaySilentWhenValidOrEmpty(t *testing.T) {
	h := captureErrLogs(t)

	// Empty optional fields are legitimate zeros — no log.
	empty, ok := normalizeFill(fillRecord{
		BillId: "b1", FillTime: "1700000000000", FillSz: "1", FillPx: "100",
		SubType: "1",
	})
	if !ok || !empty.Fee.IsZero() {
		t.Fatalf("empty fee must be a legitimate zero, got ok=%v fee=%s", ok, empty.Fee)
	}

	// Valid fees still parse.
	valid, ok := normalizeFill(fillRecord{
		BillId: "b2", FillTime: "1700000000000", FillSz: "1", FillPx: "100",
		Fee: "0.25", SubType: "1",
	})
	if !ok || valid.Fee.String() != "0.25" {
		t.Fatalf("valid fee must parse, got ok=%v fee=%s", ok, valid.Fee)
	}

	if len(h.records) != 0 {
		t.Errorf("expected no error logs, got %v", h.records)
	}
}
