package okx

import (
	"archive/zip"
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/shopspring/decimal"

	"github.com/gyzzako/wealthfolio-sync/internal/models"
)

// archiveCSVFixture is a minimal two-trade + one-non-trade archive CSV.
func archiveCSVFixture() string {
	return "billId,subType,fillTime,ts,sz,px,fee,ccy,instId,execType,tradeId,instType\n" +
		"bill-1,1,1753776000000,,0.5,62500,12.5,USDT,BTC-USDT,T,,SPOT\n" +
		"bill-2,2,1753777000000,,0.25,150,7.5,EURT,SOL-EURT,T,,SPOT\n" +
		"bill-3,8,1753778000000,,1,0,0,EUR,,B,,SPOT\n"
}

func TestParseQuarterCSVDetectsHeaderAndMapsFields(t *testing.T) {
	rows, err := parseQuarterCSV([]byte(archiveCSVFixture()))
	if err != nil {
		t.Fatalf("parseQuarterCSV: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("expected 3 rows, got %d", len(rows))
	}
	r := rows[0]
	if r.BillID != "bill-1" || r.SubType != "1" || r.FillTime != "1753776000000" {
		t.Errorf("trade row fields mis-mapped: %+v", r)
	}
	if r.Sz != "0.5" || r.Px != "62500" || r.Fee != "12.5" || r.Ccy != "USDT" || r.InstId != "BTC-USDT" {
		t.Errorf("trade row quantity/price mis-mapped: %+v", r)
	}
	if r.ExecType != "T" {
		t.Errorf("execType mis-mapped: %q", r.ExecType)
	}
	if rows[2].BillID != "bill-3" || rows[2].SubType != "8" {
		t.Errorf("non-trade row mis-mapped: %+v", rows[2])
	}
}

func TestParseQuarterCSVRejectsHeaderless(t *testing.T) {
	_, err := parseQuarterCSV([]byte("totally,garbage,row\n1,2,3\n"))
	if err == nil {
		t.Fatal("expected error for headerless CSV")
	}
	if !strings.Contains(err.Error(), "header") {
		t.Fatalf("error should mention the header row: %v", err)
	}
}

func TestParseQuarterCSVReadsFirstRowWhenOrderIsOff(t *testing.T) {
	// Columns in a different order; header must be found and mapped.
	csvBody := "px,sz,billId,subType,fillTime,instId\n" +
		"62500,0.5,bill-9,1,1753776000000,BTC-USDT\n"
	rows, err := parseQuarterCSV([]byte(csvBody))
	if err != nil {
		t.Fatalf("parseQuarterCSV: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(rows))
	}
	if rows[0].BillID != "bill-9" || rows[0].Px != "62500" || rows[0].Sz != "0.5" || rows[0].InstId != "BTC-USDT" {
		t.Errorf("fields mis-mapped: %+v", rows[0])
	}
}

// archiveServer serves the apply/get/download endpoints the importer needs.
func archiveServer(t *testing.T, fileHrefPath string, csvBody string) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v5/account/bills-history-archive", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost {
			fmt.Fprint(w, `{"code":"0","msg":"","data":[{"result":"true","ts":"1753776000000"}]}`)
			return
		}
		// GET: point at the same mux, so fileHref is an absolute URL on the test server.
		fileHref := "http://" + r.Host + fileHrefPath
		fmt.Fprintf(w, `{"code":"0","msg":"","data":[{"fileHref":%q,"state":"finished","ts":"1753776000000"}]}`, fileHref)
	})
	mux.HandleFunc(fileHrefPath, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/csv")
		fmt.Fprint(w, csvBody)
	})
	return httptest.NewServer(mux)
}

func TestImportQuarterInsertsTradesAndSkipsOthers(t *testing.T) {
	setTestEnv(t)

	csvBody := archiveCSVFixture()
	server := archiveServer(t, "/archive/2026-Q3.csv", csvBody)
	defer server.Close()

	db := openTestDB(t)
	conn := newFastConnector(db, server.URL)
	conn.now = func() time.Time {
		return time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	}

	ctx := context.Background()
	res, err := conn.ImportQuarter(ctx, "2026", "Q3", ImportOptions{})
	if err != nil {
		t.Fatalf("ImportQuarter: %v", err)
	}

	if res.Rows != 3 {
		t.Errorf("expected 3 rows, got %d", res.Rows)
	}
	if res.TradeRows != 2 {
		t.Errorf("expected 2 trade rows, got %d", res.TradeRows)
	}
	if res.NonTradeRows != 1 {
		t.Errorf("expected 1 non-trade row, got %d", res.NonTradeRows)
	}
	if res.Inserted != 2 {
		t.Errorf("expected 2 inserted, got %d", res.Inserted)
	}
	if res.Duplicates != 0 {
		t.Errorf("expected 0 duplicates, got %d", res.Duplicates)
	}
	if res.Skipped != 1 {
		t.Errorf("expected 1 skipped (non-trade), got %d", res.Skipped)
	}
	if res.Failed != 0 {
		t.Errorf("expected 0 failed, got %d", res.Failed)
	}

	// Verify DB contents.
	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM transactions WHERE source='okx'").Scan(&count); err != nil {
		t.Fatalf("count transactions: %v", err)
	}
	if count != 2 {
		t.Errorf("expected 2 transactions in DB, got %d", count)
	}
	type txnRow struct {
		ExternalID string
		Type       string
		Asset      string
		Quote      string
	}
	rows, err := db.Query("SELECT external_id, type, asset, quote_currency FROM transactions WHERE source='okx' ORDER BY external_id")
	if err != nil {
		t.Fatalf("query transactions: %v", err)
	}
	var got []txnRow
	for rows.Next() {
		var r txnRow
		if err := rows.Scan(&r.ExternalID, &r.Type, &r.Asset, &r.Quote); err != nil {
			t.Fatalf("scan row: %v", err)
		}
		got = append(got, r)
	}
	rows.Close()
	if len(got) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(got))
	}
	byID := map[string]txnRow{}
	for _, r := range got {
		byID[r.ExternalID] = r
	}
	if got, ok := byID["bill-1"]; !ok || got.Type != "BUY" || got.Asset != "BTC" || got.Quote != "USDT" {
		t.Errorf("bill-1 wrong: %+v", got)
	}
	if got, ok := byID["bill-2"]; !ok || got.Type != "SELL" || got.Asset != "SOL" || got.Quote != "EURT" {
		t.Errorf("bill-2 wrong: %+v", got)
	}

	// Re-run: everything is now a duplicate.
	res2, err := conn.ImportQuarter(ctx, "2026", "Q3", ImportOptions{})
	if err != nil {
		t.Fatalf("re-import: %v", err)
	}
	if res2.Inserted != 0 || res2.Duplicates != 2 {
		t.Errorf("expected 0 inserted / 2 duplicates on re-run, got %d / %d", res2.Inserted, res2.Duplicates)
	}

	// With includeOthers, the non-trade row is also inserted.
	res3, err := conn.ImportQuarter(ctx, "2026", "Q3", ImportOptions{IncludeOthers: true})
	if err != nil {
		t.Fatalf("import with includeOthers: %v", err)
	}
	if res3.Inserted != 1 {
		t.Errorf("expected 1 inserted (non-trade) with includeOthers, got %d", res3.Inserted)
	}
	if res3.Duplicates != 2 {
		t.Errorf("expected 2 duplicates with includeOthers, got %d", res3.Duplicates)
	}
}

func TestImportQuarterRefusesCurrentQuarter(t *testing.T) {
	setTestEnv(t)

	db := openTestDB(t)
	conn := newFastConnector(db, "http://127.0.0.1:1") // never contacted
	conn.now = func() time.Time {
		return time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	}

	_, err := conn.ImportQuarter(context.Background(), "2026", "Q4", ImportOptions{})
	if err == nil {
		t.Fatal("expected error for current quarter")
	}
	if !strings.Contains(err.Error(), "current quarter") {
		t.Fatalf("error should mention the current quarter: %v", err)
	}
}

func TestImportQuarterRefusesUnsupportedYear(t *testing.T) {
	setTestEnv(t)

	db := openTestDB(t)
	conn := newFastConnector(db, "http://127.0.0.1:1")
	conn.now = func() time.Time {
		return time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	}

	_, err := conn.ImportQuarter(context.Background(), "2027", "Q1", ImportOptions{})
	if err == nil {
		t.Fatal("expected error for future quarter")
	}
	if !strings.Contains(err.Error(), "past quarters") {
		t.Fatalf("error should mention past quarters: %v", err)
	}
}

func TestRowTransactionSkipsUnparseableTrade(t *testing.T) {
	// Trade row with empty sz — must be skipped.
	_, ok := rowTransaction(archiveRow{BillID: "bill-x", SubType: "1", FillTime: "1753776000000", Sz: "", Px: "100"})
	if ok {
		t.Error("expected ok=false for trade row with missing sz")
	}
	// Trade row with unparseable price — must be skipped.
	_, ok = rowTransaction(archiveRow{BillID: "bill-x", SubType: "1", FillTime: "1753776000000", Sz: "0.5", Px: "not-a-number"})
	if ok {
		t.Error("expected ok=false for trade row with unparseable px")
	}
	// Trade row with unparseable fillTime but valid ts — must be accepted (ts fallback).
	txn, ok := rowTransaction(archiveRow{BillID: "bill-y", SubType: "1", FillTime: "garbage", Ts: "1753776000000", Sz: "0.5", Px: "100", InstId: "BTC-USDT"})
	if !ok {
		t.Error("expected ok=true for trade row with ts fallback")
	} else if txn.Timestamp != 1753776000000 {
		t.Errorf("expected ts fallback timestamp 1753776000000, got %d", txn.Timestamp)
	}
	// Trade row with a valid fillTime — fillTime wins.
	txn2, ok := rowTransaction(archiveRow{BillID: "bill-z", SubType: "2", FillTime: "1753776000001", Ts: "1753776000000", Sz: "0.5", Px: "100", InstId: "BTC-USDT"})
	if !ok {
		t.Error("expected ok=true")
	} else if txn2.Timestamp != 1753776000001 {
		t.Errorf("expected fillTime to win, got %d", txn2.Timestamp)
	}
}

func TestParseQuarterCSVAllowsBareQuotes(t *testing.T) {
	// The real archive file is not RFC 4180: bare quotes appear in cells.
	csvBody := "billId,subType,sz,px,fillTime,instId\n" +
		"bill-ok,1,0.5,62500,1753776000000,BTC-USDT\"with-a-quote\n"
	rows, err := parseQuarterCSV([]byte(csvBody))
	if err != nil {
		t.Fatalf("parseQuarterCSV: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(rows))
	}
	if rows[0].BillID != "bill-ok" || rows[0].Sz != "0.5" || rows[0].Px != "62500" {
		t.Errorf("fields mis-mapped: %+v", rows[0])
	}
}

func TestParseQuarterCSVStripsBOM(t *testing.T) {
	body := "\xef\xbb\xbf" + "billId,subType,sz,px,fillTime,instId\n" +
		"bill-1,1,0.5,62500,1753776000000,BTC-USDT\n"
	rows, err := parseQuarterCSV([]byte(body))
	if err != nil {
		t.Fatalf("parseQuarterCSV: %v", err)
	}
	if len(rows) != 1 || rows[0].BillID != "bill-1" {
		t.Fatalf("expected 1 row with bill-1, got %+v", rows)
	}
}

func TestImportQuarterWritesKeepFile(t *testing.T) {
	setTestEnv(t)

	csvBody := archiveCSVFixture()
	server := archiveServer(t, "/archive/2026-Q3.csv", csvBody)
	defer server.Close()

	db := openTestDB(t)
	conn := newFastConnector(db, server.URL)
	conn.now = func() time.Time {
		return time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	}

	keepDir := t.TempDir()
	keepPath := keepDir + "/archive.csv"

	res, err := conn.ImportQuarter(context.Background(), "2026", "Q3", ImportOptions{KeepFile: keepPath})
	if err != nil {
		t.Fatalf("ImportQuarter: %v", err)
	}
	if res.KeptFile != keepPath {
		t.Errorf("expected KeptFile=%s, got %s", keepPath, res.KeptFile)
	}
	data, err := os.ReadFile(keepPath)
	if err != nil {
		t.Fatalf("read keep file: %v", err)
	}
	if string(data) != csvBody {
		t.Errorf("keep file contents mismatch")
	}
}

func TestImportQuarterSkipApplyDoesNotPost(t *testing.T) {
	setTestEnv(t)

	postHits := 0
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v5/account/bills-history-archive", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost {
			postHits++
			t.Errorf("skip-apply must not POST the apply endpoint")
			fmt.Fprint(w, `{"code":"0","msg":"","data":[{"result":"true","ts":"1753776000000"}]}`)
			return
		}
		fileHref := "http://" + r.Host + "/archive/2026-Q3.csv"
		fmt.Fprintf(w, `{"code":"0","msg":"","data":[{"fileHref":%q,"state":"finished","ts":"1753776000000"}]}`, fileHref)
	})
	mux.HandleFunc("/archive/2026-Q3.csv", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/csv")
		fmt.Fprint(w, archiveCSVFixture())
	})
	server := httptest.NewServer(mux)
	defer server.Close()

	db := openTestDB(t)
	conn := newFastConnector(db, server.URL)
	conn.now = func() time.Time {
		return time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	}

	res, err := conn.ImportQuarter(context.Background(), "2026", "Q3", ImportOptions{SkipApply: true})
	if err != nil {
		t.Fatalf("ImportQuarter: %v", err)
	}
	if postHits != 0 {
		t.Errorf("expected 0 POST hits, got %d", postHits)
	}
	if res.Inserted != 2 || res.Skipped != 1 {
		t.Errorf("expected 2 inserted + 1 skipped, got %+v", res)
	}
}

func TestImportQuarterDryRunInsertsNothing(t *testing.T) {
	setTestEnv(t)

	server := archiveServer(t, "/archive/2026-Q3.csv", archiveCSVFixture())
	defer server.Close()

	db := openTestDB(t)
	conn := newFastConnector(db, server.URL)
	conn.now = func() time.Time {
		return time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	}

	res, err := conn.ImportQuarter(context.Background(), "2026", "Q3", ImportOptions{DryRun: true})
	if err != nil {
		t.Fatalf("ImportQuarter: %v", err)
	}
	if res.Inserted != 2 {
		t.Errorf("expected 2 would-be-inserted trades, got %d", res.Inserted)
	}
	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM transactions").Scan(&count); err != nil {
		t.Fatalf("count transactions: %v", err)
	}
	if count != 0 {
		t.Errorf("dry-run must insert nothing; found %d rows", count)
	}
}

func zippedArchiveFixture(t *testing.T, csvBody string) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := zip.NewWriter(&buf)
	f, err := w.Create("bills_history_archive_2026-07-01_2026-10-01.csv")
	if err != nil {
		t.Fatalf("zip create: %v", err)
	}
	if _, err := f.Write([]byte(csvBody)); err != nil {
		t.Fatalf("zip write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("zip close: %v", err)
	}
	return buf.Bytes()
}

func TestImportQuarterDownloadsZippedArchive(t *testing.T) {
	setTestEnv(t)

	zipBytes := zippedArchiveFixture(t, archiveCSVFixture())
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v5/account/bills-history-archive", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost {
			fmt.Fprint(w, `{"code":"0","msg":"","data":[{"result":"true","ts":"1753776000000"}]}`)
			return
		}
		fileHref := "http://" + r.Host + "/archive/2026-Q3.zip"
		fmt.Fprintf(w, `{"code":"0","msg":"","data":[{"fileHref":%q,"state":"finished","ts":"1753776000000"}]}`, fileHref)
	})
	mux.HandleFunc("/archive/2026-Q3.zip", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/zip")
		w.Write(zipBytes)
	})
	server := httptest.NewServer(mux)
	defer server.Close()

	db := openTestDB(t)
	conn := newFastConnector(db, server.URL)
	conn.now = func() time.Time {
		return time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	}

	res, err := conn.ImportQuarter(context.Background(), "2026", "Q3", ImportOptions{})
	if err != nil {
		t.Fatalf("ImportQuarter: %v", err)
	}
	if res.Inserted != 2 || res.Skipped != 1 {
		t.Errorf("expected 2 inserted + 1 skipped, got %+v", res)
	}
}

func TestExtractCSVFromZipRejectsNoCSVEntry(t *testing.T) {
	var buf bytes.Buffer
	w := zip.NewWriter(&buf)
	f, err := w.Create("notes.txt")
	if err != nil {
		t.Fatalf("zip create: %v", err)
	}
	fmt.Fprint(f, "not a csv")
	if err := w.Close(); err != nil {
		t.Fatalf("zip close: %v", err)
	}
	if _, err := extractCSVFromZip(buf.Bytes()); err == nil {
		t.Fatal("expected error for zip without a CSV entry")
	}
}

func TestParseQuarterCSVStripsApostropheWrappedIds(t *testing.T) {
	// The real archive wraps large integer ids in single quotes for spreadsheet safety.
	csvBody := "instType,billId,subType,ts,sz,px\n" +
		"SPOT,'9000000000000000001,1,1750000001000,1.5,62500\n"
	rows, err := parseQuarterCSV([]byte(csvBody))
	if err != nil {
		t.Fatalf("parseQuarterCSV: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(rows))
	}
	if rows[0].BillID != "9000000000000000001" {
		t.Errorf("expected apostrophes stripped, got %q", rows[0].BillID)
	}
}
func conversionCSVFixture() string {
	return "instType,billId,subType,ts,balChg,sz,px,fee,ccy,instId,ordId,execType,fillTime,tradeId,clOrdId\n" +
		"SPOT,'9000000000000000001,321,1750000001000,-1000.25,1000.25,95.5,0,EUR,SOL-EUR-CONVERT,'9000000000000000101,T,1750000001000,'9000000000000000111,settleBlkAAA\n" +
		"SPOT,'9000000000000000002,320,1750000001000,10.5,10.5,95.5,0,SOL,SOL-EUR-CONVERT,'9000000000000000101,T,1750000001000,'9000000000000000111,settleBlkAAA\n" +
		"SPOT,'9000000000000000003,320,1750000002000,-0.5,0.5,60000.25,0,BTC,BTC-EUR-CONVERT,'9000000000000000103,T,1750000002000,'9000000000000000112,settleBlkBBB\n" +
		"SPOT,'9000000000000000004,321,1750000002000,30000.125,30000.125,60000.25,0,EUR,BTC-EUR-CONVERT,'9000000000000000103,T,1750000002000,'9000000000000000112,settleBlkBBB\n" +
		"SPOT,bill-5,1,1750000003000,1.4,0.4,62500,0,USDT,BTC-USDT,9000000000000000102,T,1750000003000,1234567890123456789,settleBlkC\n" +
		"SPOT,bill-6,11,1750000004000,1200,0,0,0,EUR,-,,,,1750000004000,\n" +
		"SPOT,bill-7,320,1750000005000,9,9,100,0,ETH,ETH-EUR-CONVERT,'3333333333333333333,T,1750000005000,'4444444444444444444,settleBlkCCC\n"
}

func TestMergeConversionLegsMergesPairIntoOneBuy(t *testing.T) {
	rows, err := parseQuarterCSV([]byte(conversionCSVFixture()))
	if err != nil {
		t.Fatalf("parseQuarterCSV: %v", err)
	}
	merged, leftover := mergeConversions(rows)
	if len(leftover) != 3 { // raw trade + deposit + unpaired leg
		t.Fatalf("expected 3 leftover rows, got %d: %+v", len(leftover), leftover)
	}
	if len(merged) != 2 {
		t.Fatalf("expected 2 merged conversions, got %d", len(merged))
	}
	// Find the SOL conversion.
	var solTx *models.Transaction
	for i := range merged {
		if merged[i].Asset == "SOL" {
			tx := merged[i]
			solTx = &tx
		}
	}
	if solTx == nil {
		t.Fatal("expected a SOL conversion")
	}
	if solTx.Type != models.TxTypeBuy {
		t.Errorf("SOL conversion should be BUY, got %s", solTx.Type)
	}
	if solTx.ExternalID != "9000000000000000111" {
		t.Errorf("expected tradeId external id, got %q", solTx.ExternalID)
	}
	if !solTx.Quantity.Equal(decimal.RequireFromString("10.5")) {
		t.Errorf("quantity mismatch: %s", solTx.Quantity)
	}
	if !solTx.Price.Equal(decimal.RequireFromString("95.5")) {
		t.Errorf("price mismatch: %s", solTx.Price)
	}
	if !solTx.Amount.Equal(decimal.RequireFromString("1000.25")) {
		t.Errorf("amount mismatch: %s", solTx.Amount)
	}
	if solTx.QuoteCurrency != "EUR" {
		t.Errorf("quote mismatch: %s", solTx.QuoteCurrency)
	}
	if solTx.Timestamp != 1750000001000 {
		t.Errorf("timestamp mismatch: %d", solTx.Timestamp)
	}
	if solTx.Metadata["conversion"] != "true" {
		t.Errorf("expected conversion metadata, got %v", solTx.Metadata)
	}
}

func TestMergeConversionLegsSellDirection(t *testing.T) {
	rows, err := parseQuarterCSV([]byte(conversionCSVFixture()))
	if err != nil {
		t.Fatalf("parseQuarterCSV: %v", err)
	}
	merged, _ := mergeConversions(rows)
	var btcTx *models.Transaction
	for i := range merged {
		if merged[i].Asset == "BTC" {
			tx := merged[i]
			btcTx = &tx
		}
	}
	if btcTx == nil {
		t.Fatal("expected a BTC conversion")
	}
	if btcTx.Type != models.TxTypeSell {
		t.Errorf("BTC conversion should be SELL (asset leg negative), got %s", btcTx.Type)
	}
	if !btcTx.Amount.Equal(decimal.RequireFromString("30000.125")) {
		t.Errorf("amount mismatch: %s", btcTx.Amount)
	}
}

func TestMergeConversionLegsRejectsZeroBalChg(t *testing.T) {
	legs := []archiveRow{
		{SubType: "320", Ccy: "SOL", Sz: "10", Px: "90", BalChg: "0", InstId: "SOL-EUR-CONVERT", TradeID: "t1", Ts: "1750000001000", FillTime: "1750000001000"},
		{SubType: "321", Ccy: "EUR", Sz: "900", Px: "90", BalChg: "-900", InstId: "SOL-EUR-CONVERT", TradeID: "t1", Ts: "1750000001000", FillTime: "1750000001000"},
	}
	if _, ok := mergeConversionLegs(legs); ok {
		t.Error("expected zero balChg to be rejected")
	}
}

func TestMergeConversionLegsRejectsMissingParts(t *testing.T) {
	// Not a CONVERT instId: reject.
	legs := []archiveRow{
		{SubType: "320", Ccy: "SOL", Sz: "10", Px: "90", BalChg: "10", InstId: "SOL-EUR", TradeID: "t1", Ts: "1", FillTime: "1"},
		{SubType: "321", Ccy: "EUR", Sz: "900", Px: "90", BalChg: "-900", InstId: "SOL-EUR", TradeID: "t1", Ts: "1", FillTime: "1"},
	}
	if _, ok := mergeConversionLegs(legs); ok {
		t.Error("expected non-CONVERT instId to be rejected")
	}
	// Single leg: reject.
	if _, ok := mergeConversionLegs(legs[:1]); ok {
		t.Error("expected single leg to be rejected")
	}
	// Missing asset leg (asset ccy not present): reject.
	legs[0].Ccy = "SOL"
	legs[1].Ccy = "USDT" // quote leg mismatch
	if _, ok := mergeConversionLegs(legs); ok {
		t.Error("expected missing quote leg to be rejected")
	}
}

func TestImportQuarterMergesConversions(t *testing.T) {
	setTestEnv(t)

	server := archiveServer(t, "/archive/2026-Q3.csv", conversionCSVFixture())
	defer server.Close()

	db := openTestDB(t)
	conn := newFastConnector(db, server.URL)
	conn.now = func() time.Time {
		return time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	}

	res, err := conn.ImportQuarter(context.Background(), "2026", "Q3", ImportOptions{})
	if err != nil {
		t.Fatalf("ImportQuarter: %v", err)
	}
	if res.Rows != 7 {
		t.Errorf("expected 7 rows, got %d", res.Rows)
	}
	if res.TradeRows != 3 {
		t.Errorf("expected 3 trade rows (2 conversions + 1 raw trade), got %d", res.TradeRows)
	}
	if res.NonTradeRows != 2 {
		t.Errorf("expected 2 non-trade rows (deposit + unpaired leg), got %d", res.NonTradeRows)
	}
	if res.Inserted != 3 {
		t.Errorf("expected 3 inserted, got %d", res.Inserted)
	}
	if res.Skipped != 2 {
		t.Errorf("expected 2 skipped (deposit + unpaired leg), got %d", res.Skipped)
	}
	if res.Duplicates != 0 {
		t.Errorf("expected 0 duplicates, got %d", res.Duplicates)
	}
	if res.Failed != 0 {
		t.Errorf("expected 0 failed, got %d", res.Failed)
	}

	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM transactions WHERE source='okx'").Scan(&count); err != nil {
		t.Fatalf("count transactions: %v", err)
	}
	if count != 3 {
		t.Fatalf("expected 3 transactions in DB, got %d", count)
	}

	// Both merged conversions are deduped by their shared tradeId.
	type txnRow struct {
		ExternalID string
		Type       string
		Asset      string
		Quantity   string
		Price      string
		Amount     string
		Quote      string
		Timestamp  int64
	}
	rows, err := db.Query("SELECT external_id, type, asset, quantity, price, amount, quote_currency, timestamp FROM transactions WHERE source='okx' ORDER BY external_id")
	if err != nil {
		t.Fatalf("query transactions: %v", err)
	}
	var got []txnRow
	for rows.Next() {
		var r txnRow
		if err := rows.Scan(&r.ExternalID, &r.Type, &r.Asset, &r.Quantity, &r.Price, &r.Amount, &r.Quote, &r.Timestamp); err != nil {
			t.Fatalf("scan row: %v", err)
		}
		got = append(got, r)
	}
	byID := map[string]txnRow{}
	for _, r := range got {
		byID[r.ExternalID] = r
	}
	sol, ok := byID["9000000000000000111"]
	if !ok {
		t.Fatal("expected SOL conversion in DB by tradeId")
	}
	if sol.Type != "BUY" || sol.Asset != "SOL" || sol.Quote != "EUR" {
		t.Errorf("SOL conversion row mismatch: %+v", sol)
	}
	if !decimal.RequireFromString(sol.Quantity).Equal(decimal.RequireFromString("10.5")) {
		t.Errorf("SOL quantity mismatch: %s", sol.Quantity)
	}
	if !decimal.RequireFromString(sol.Amount).Equal(decimal.RequireFromString("1000.25")) {
		t.Errorf("SOL amount mismatch: %s", sol.Amount)
	}
	if sol.Timestamp != 1750000001000 {
		t.Errorf("SOL timestamp mismatch: %d", sol.Timestamp)
	}

	btc, ok := byID["9000000000000000112"]
	if !ok {
		t.Fatal("expected BTC conversion in DB by tradeId")
	}
	if btc.Type != "SELL" || btc.Asset != "BTC" || btc.Quote != "EUR" {
		t.Errorf("BTC conversion row mismatch: %+v", btc)
	}

	if _, ok := byID["bill-5"]; !ok {
		t.Error("expected raw spot trade to remain in DB")
	}

	// Second run must dedup everything.
	res2, err := conn.ImportQuarter(context.Background(), "2026", "Q3", ImportOptions{})
	if err != nil {
		t.Fatalf("ImportQuarter (second run): %v", err)
	}
	if res2.Inserted != 0 {
		t.Errorf("expected 0 inserted on re-run, got %d", res2.Inserted)
	}
	if res2.Duplicates != 3 {
		t.Errorf("expected 3 duplicates on re-run, got %d", res2.Duplicates)
	}
}

func TestImportQuarterDryRunCountsMergedConversions(t *testing.T) {
	setTestEnv(t)

	server := archiveServer(t, "/archive/2026-Q3.csv", conversionCSVFixture())
	defer server.Close()

	db := openTestDB(t)
	conn := newFastConnector(db, server.URL)
	conn.now = func() time.Time {
		return time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	}

	res, err := conn.ImportQuarter(context.Background(), "2026", "Q3", ImportOptions{DryRun: true})
	if err != nil {
		t.Fatalf("ImportQuarter: %v", err)
	}
	if res.Inserted != 3 {
		t.Errorf("expected 3 would-be-inserted (2 conversions + 1 trade), got %d", res.Inserted)
	}
	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM transactions").Scan(&count); err != nil {
		t.Fatalf("count transactions: %v", err)
	}
	if count != 0 {
		t.Errorf("dry-run must insert nothing; found %d rows", count)
	}
}

func TestArchiveRowsExposeBalChg(t *testing.T) {
	rows, err := parseQuarterCSV([]byte(conversionCSVFixture()))
	if err != nil {
		t.Fatalf("parseQuarterCSV: %v", err)
	}
	if len(rows) != 7 {
		t.Fatalf("expected 7 rows, got %d", len(rows))
	}
	if rows[1].BalChg != "10.5" {
		t.Errorf("balChg mis-mapped: %q", rows[1].BalChg)
	}
	if rows[0].BalChg != "-1000.25" {
		t.Errorf("balChg mis-mapped: %q", rows[0].BalChg)
	}
}

func TestParseDecimalStrict(t *testing.T) {
	// Empty is a legitimate zero; invalid input must be an error so callers
	// can reject the row instead of silently writing zero.
	if d, err := parseDecimal(""); err != nil || !d.IsZero() {
		t.Errorf("empty: got (%s, %v), want (0, nil)", d, err)
	}
	if d, err := parseDecimal("  1.5  "); err != nil || !d.Equal(decimal.RequireFromString("1.5")) {
		t.Errorf("trimmed: got (%s, %v), want (1.5, nil)", d, err)
	}
	if _, err := parseDecimal("not-a-number"); err == nil {
		t.Error("expected an error for invalid input")
	}
}

func TestRowTransactionRejectsCorruptNonTrade(t *testing.T) {
	// Non-trade rows with corrupt decimals are rejected, not zeroed.
	base := archiveRow{BillID: "bill-n1", SubType: "8", FillTime: "1753778000000", Ccy: "EUR"}

	corrupt := base
	corrupt.Sz = "abc"
	if _, ok := rowTransaction(corrupt); ok {
		t.Error("expected corrupt sz to reject a non-trade row")
	}

	corruptFee := base
	corruptFee.Sz = "1"
	corruptFee.Fee = "xyz"
	if _, ok := rowTransaction(corruptFee); ok {
		t.Error("expected corrupt fee to reject a non-trade row")
	}

	// Empty fields are legitimate zeros and stay accepted.
	empty := base
	empty.Sz = ""
	empty.Fee = ""
	txn, ok := rowTransaction(empty)
	if !ok {
		t.Fatal("expected empty fields to be accepted as zeros")
	}
	if !txn.Quantity.IsZero() || !txn.Amount.IsZero() || !txn.Fee.IsZero() {
		t.Errorf("expected zero quantity/amount/fee, got %s/%s/%s", txn.Quantity, txn.Amount, txn.Fee)
	}
}

func TestRowTransactionRejectsCorruptTradeFee(t *testing.T) {
	// The trade path is strict about quantity/price already; a corrupt fee
	// must reject the row too instead of silently zeroing the fee.
	row := archiveRow{BillID: "bill-t1", SubType: "1", FillTime: "1753776000000", Sz: "0.5", Px: "100", Fee: "abc", InstId: "BTC-USDT"}
	if _, ok := rowTransaction(row); ok {
		t.Error("expected corrupt trade fee to reject the row")
	}
	row.Fee = ""
	if _, ok := rowTransaction(row); !ok {
		t.Error("expected empty trade fee to be accepted as zero")
	}
}

func TestMergeConversionLegsRejectsCorruptFee(t *testing.T) {
	legs := []archiveRow{
		{SubType: "320", Ccy: "SOL", Sz: "10", Px: "90", BalChg: "10", InstId: "SOL-EUR-CONVERT", TradeID: "t1", Ts: "1750000001000", FillTime: "1750000001000"},
		{SubType: "321", Ccy: "EUR", Sz: "900", Px: "90", BalChg: "-900", InstId: "SOL-EUR-CONVERT", TradeID: "t1", Ts: "1750000001000", FillTime: "1750000001000", Fee: "abc"},
	}
	if _, ok := mergeConversionLegs(legs); ok {
		t.Error("expected corrupt quote-leg fee to reject the merge")
	}
	// The fee comes from the quote leg; an unparseable asset-leg fee is
	// irrelevant, and an empty quote-leg fee merges as zero.
	legs[0].Fee = "abc"
	legs[1].Fee = ""
	if _, ok := mergeConversionLegs(legs); !ok {
		t.Error("expected empty quote-leg fee to merge as zero")
	}
}

func TestImportQuarterCountsCorruptRowsAsSkipped(t *testing.T) {
	setTestEnv(t)

	// A corrupt non-trade row must be counted as skipped, not inserted with
	// silently zeroed values.
	csvBody := "billId,subType,fillTime,ts,sz,px,fee,ccy,instId,execType,tradeId,instType\n" +
		"bill-c1,1,1753776000000,,0.5,62500,12.5,USDT,BTC-USDT,T,,SPOT\n" +
		"bill-c2,8,1753778000000,,abc,0,0,EUR,,B,,SPOT\n" +
		"bill-c3,8,1753779000000,,1,0,0,EUR,,B,,SPOT\n"
	server := archiveServer(t, "/archive/2026-Q3.csv", csvBody)
	defer server.Close()

	db := openTestDB(t)
	conn := newFastConnector(db, server.URL)
	conn.now = func() time.Time { return time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC) }

	res, err := conn.ImportQuarter(context.Background(), "2026", "Q3", ImportOptions{IncludeOthers: true})
	if err != nil {
		t.Fatalf("ImportQuarter: %v", err)
	}
	if res.Rows != 3 || res.TradeRows != 1 || res.NonTradeRows != 2 {
		t.Errorf("row counts: rows=%d trades=%d nonTrades=%d, want 3/1/2", res.Rows, res.TradeRows, res.NonTradeRows)
	}
	if res.Inserted != 2 {
		t.Errorf("expected 2 inserted (clean trade + clean non-trade), got %d", res.Inserted)
	}
	if res.Skipped != 1 {
		t.Errorf("expected 1 skipped (corrupt non-trade), got %d", res.Skipped)
	}
	if res.Failed != 0 {
		t.Errorf("expected 0 failed, got %d", res.Failed)
	}

	var corruptCount int
	if err := db.QueryRow("SELECT COUNT(*) FROM transactions WHERE external_id='bill-c2'").Scan(&corruptCount); err != nil {
		t.Fatalf("count corrupt: %v", err)
	}
	if corruptCount != 0 {
		t.Error("corrupt row must not be inserted")
	}
}
