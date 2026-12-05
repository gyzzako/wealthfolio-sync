package okx

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gyzzako/wealthfolio-sync/internal/connectors"
)

// TestNormalizeLogsMissingTimestamp pins the attribution rule for records
// the normalizers reject because no usable timestamp exists: the rejection
// is counted in errCount, and now also logged loudly with leg and
// external_id so operators can find the dropped record.
func TestNormalizeLogsMissingTimestamp(t *testing.T) {
	logs := captureErrLogs(t)

	if _, ok := normalizeFill(fillRecord{BillId: "bill-1"}); ok {
		t.Error("fill without timestamp must be rejected")
	}
	if !logs.findErrLog(map[string]string{"leg": "fills", "external_id": "bill-1"}) {
		t.Error("fill rejection not logged with leg/external_id")
	}

	if _, ok := normalizeDeposit(depositRecord{DepId: "dep-1"}); ok {
		t.Error("deposit without timestamp must be rejected")
	}
	if !logs.findErrLog(map[string]string{"leg": "deposits", "external_id": "dep-1"}) {
		t.Error("deposit rejection not logged")
	}

	if _, ok := normalizeWithdrawal(withdrawalRecord{WdId: "wd-1", Ts: "not-a-number"}); ok {
		t.Error("withdrawal with garbage timestamp must be rejected")
	}
	if !logs.findErrLog(map[string]string{"leg": "withdrawals", "external_id": "wd-1"}) {
		t.Error("withdrawal rejection not logged")
	}

	if _, ok := normalizeBill(billRecord{BillId: "bill-2"}); ok {
		t.Error("bill without timestamp must be rejected")
	}
	if !logs.findErrLog(map[string]string{"leg": "bills", "external_id": "bill-2"}) {
		t.Error("bill rejection not logged")
	}
}

// servesPages returns a server that serves pages for the given endpoint:
// the first request (no `after` cursor) gets page1, subsequent ones page2.
func servesPages(t *testing.T, endpoint string, page1, page2 []interface{}, requests *int32) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.TrimSuffix(r.URL.Path, "/") == endpoint {
			atomic.AddInt32(requests, 1)
			if r.URL.Query().Get("after") == "" {
				w.Write([]byte(envelope(t, page1)))
				return
			}
			w.Write([]byte(envelope(t, page2)))
			return
		}
		w.Write([]byte(envelope(t, []interface{}{})))
	}))
}

func toInterfaces(maps []map[string]interface{}) []interface{} {
	out := make([]interface{}, 0, len(maps))
	for _, m := range maps {
		out = append(out, m)
	}
	return out
}

// TestSyncFillsContinuesWhenOldestLacksTimestamp: the fills `after` cursor
// is ID-based (BillId), so a timestamp-less oldest record must not stop
// pagination — the guard is skipped loudly and the walk continues. Before
// the fix, oldestTS=0 satisfied `oldestTS <= begin` and silently truncated
// the leg's history.
func TestSyncFillsContinuesWhenOldestLacksTimestamp(t *testing.T) {
	setTestEnv(t)
	db := openTestDB(t)

	page1 := makeFills(100, "nt-page1-", 1767225600000)
	page1[99]["fillTime"] = ""
	page1[99]["ts"] = ""
	page2 := makeFills(3, "nt-page2-", 1767225601000)

	var requests int32
	server := servesPages(t, "/api/v5/trade/fills-history", toInterfaces(page1), toInterfaces(page2), &requests)
	defer server.Close()

	c := newFastConnector(db, server.URL)
	c.now = func() time.Time { return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC) }

	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "okx"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	// 99 valid fills from page 1 (the timestamp-less oldest is rejected and
	// logged) + 3 from page 2: the second page proves pagination continued.
	if res.NewCount != 102 {
		t.Errorf("expected 102 new, got %d (errors=%d duplicates=%d)", res.NewCount, res.Errors, res.Duplicates)
	}
	if res.Errors != 1 {
		t.Errorf("expected 1 rejected record, got %d", res.Errors)
	}
	if atomic.LoadInt32(&requests) < 2 {
		t.Errorf("expected at least 2 fills requests, got %d", atomic.LoadInt32(&requests))
	}
}

// TestSyncBillsContinuesWhenOldestLacksTimestamp: same ID-cursor shape as
// fills (after=BillId).
func TestSyncBillsContinuesWhenOldestLacksTimestamp(t *testing.T) {
	setTestEnv(t)
	db := openTestDB(t)

	page1 := makeBillRecords(100, "bt-page1-", "1767225600000")
	page1[99]["ts"] = ""
	page2 := makeBillRecords(3, "bt-page2-", "1767225601000")

	var requests int32
	server := servesPages(t, "/api/v5/account/bills", toInterfaces(page1), toInterfaces(page2), &requests)
	defer server.Close()

	c := newFastConnector(db, server.URL)
	c.now = func() time.Time { return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC) }

	res, err := c.Sync(context.Background(), connectors.SyncState{Source: "okx"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if res.NewCount != 102 {
		t.Errorf("expected 102 new, got %d (errors=%d duplicates=%d)", res.NewCount, res.Errors, res.Duplicates)
	}
	if res.Errors != 1 {
		t.Errorf("expected 1 rejected record, got %d", res.Errors)
	}
	if atomic.LoadInt32(&requests) < 2 {
		t.Errorf("expected at least 2 bills requests, got %d", atomic.LoadInt32(&requests))
	}
}

// TestSyncDepositsStopsLoudlyWhenOldestLacksTimestamp: the deposits `after`
// cursor is built from the oldest record's timestamp — without a usable one
// pagination cannot continue. The stop is kept (continuing with a garbage
// cursor would spin or error), but it must be loud.
func TestSyncDepositsStopsLoudlyWhenOldestLacksTimestamp(t *testing.T) {
	logs := captureErrLogs(t)
	setTestEnv(t)
	db := openTestDB(t)

	page1 := makeDepositRecords(100, "dt-page1-", "1767225600000")
	page1[99]["ts"] = ""
	page2 := makeDepositRecords(3, "dt-page2-", "1767225601000")

	var requests int32
	server := servesPages(t, "/api/v5/asset/deposit-history", toInterfaces(page1), toInterfaces(page2), &requests)
	defer server.Close()

	c := newFastConnector(db, server.URL)
	c.now = func() time.Time { return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC) }

	if _, err := c.Sync(context.Background(), connectors.SyncState{Source: "okx"}); err != nil {
		t.Fatalf("sync: %v", err)
	}
	if atomic.LoadInt32(&requests) != 1 {
		t.Errorf("expected pagination to stop after page 1, got %d requests", atomic.LoadInt32(&requests))
	}
	if !logs.findErrLog(map[string]string{"leg": "deposits"}) {
		t.Error("loud stop not logged for deposits leg")
	}
}

// TestSyncWithdrawalsStopsLoudlyWhenOldestLacksTimestamp: same ts-cursor
// shape as deposits.
func TestSyncWithdrawalsStopsLoudlyWhenOldestLacksTimestamp(t *testing.T) {
	logs := captureErrLogs(t)
	setTestEnv(t)
	db := openTestDB(t)

	page1 := makeWithdrawalRecords(100, "wt-page1-", "1767225600000")
	page1[99]["ts"] = ""
	page2 := makeWithdrawalRecords(3, "wt-page2-", "1767225601000")

	var requests int32
	server := servesPages(t, "/api/v5/asset/withdrawal-history", toInterfaces(page1), toInterfaces(page2), &requests)
	defer server.Close()

	c := newFastConnector(db, server.URL)
	c.now = func() time.Time { return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC) }

	if _, err := c.Sync(context.Background(), connectors.SyncState{Source: "okx"}); err != nil {
		t.Fatalf("sync: %v", err)
	}
	if atomic.LoadInt32(&requests) != 1 {
		t.Errorf("expected pagination to stop after page 1, got %d requests", atomic.LoadInt32(&requests))
	}
	if !logs.findErrLog(map[string]string{"leg": "withdrawals"}) {
		t.Error("loud stop not logged for withdrawals leg")
	}
}
