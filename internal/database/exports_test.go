package database

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/shopspring/decimal"

	"github.com/example/wealthfolio-sync/internal/models"
)

func setupExportTestDB(t *testing.T) *DB {
	t.Helper()
	db, err := Open(":memory:")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return db
}

func insertExportTestTxn(t *testing.T, db *DB, externalID string) int64 {
	t.Helper()
	qty, _ := decimal.NewFromString("1")
	price, _ := decimal.NewFromString("50000")
	amount, _ := decimal.NewFromString("50000")
	fee, _ := decimal.NewFromString("0")
	txn := models.Transaction{
		Source:        "test",
		Account:       "acc",
		ExternalID:    externalID,
		Type:          models.TxTypeBuy,
		Asset:         "BTC",
		Quantity:      qty,
		QuoteCurrency: "USD",
		Price:         price,
		Amount:        amount,
		Fee:           fee,
		FeeCurrency:   "USD",
		Timestamp:     1234567890,
	}
	inserted, err := InsertTransaction(db, txn)
	if err != nil {
		t.Fatalf("insert txn %s: %v", externalID, err)
	}
	if !inserted {
		t.Fatalf("insert txn %s: duplicate", externalID)
	}
	var id int64
	if err := db.QueryRow("SELECT id FROM transactions WHERE external_id=?", externalID).Scan(&id); err != nil {
		t.Fatalf("scan id for %s: %v", externalID, err)
	}
	return id
}

func exportRowByTxn(t *testing.T, rows []ExportRow, txnID int64) ExportRow {
	t.Helper()
	for _, r := range rows {
		if r.TransactionID == txnID {
			return r
		}
	}
	t.Fatalf("no export row for transaction %d", txnID)
	return ExportRow{}
}

func txnExportedAt(t *testing.T, db *DB, txnID int64) *int64 {
	t.Helper()
	var exportedAt *int64
	if err := db.QueryRow("SELECT exported_at FROM transactions WHERE id=?", txnID).Scan(&exportedAt); err != nil {
		t.Fatalf("scan exported_at for %d: %v", txnID, err)
	}
	return exportedAt
}

func TestExportRowsLifecycle(t *testing.T) {
	db := setupExportTestDB(t)
	id1 := insertExportTestTxn(t, db, "a")
	id2 := insertExportTestTxn(t, db, "b")
	other := insertExportTestTxn(t, db, "other")
	ids := []int64{id1, id2}
	now := time.Now().UnixMilli()

	rows, err := CreateExportRows(db, ids, DestinationWealthfolioCSV, now)
	if err != nil {
		t.Fatalf("CreateExportRows: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(rows))
	}
	for _, id := range ids {
		r := exportRowByTxn(t, rows, id)
		if r.Status != ExportStatusPending {
			t.Fatalf("txn %d: expected PENDING, got %q", id, r.Status)
		}
		if r.Attempts != 0 {
			t.Fatalf("txn %d: expected attempts 0, got %d", id, r.Attempts)
		}
		if r.Destination != DestinationWealthfolioCSV {
			t.Fatalf("txn %d: unexpected destination %q", id, r.Destination)
		}
	}

	// Re-creating the same rows is a no-op (UNIQUE); the retry path reuses them.
	rowsRetry, err := CreateExportRows(db, ids, DestinationWealthfolioCSV, now+1)
	if err != nil {
		t.Fatalf("CreateExportRows retry: %v", err)
	}
	if len(rowsRetry) != 2 {
		t.Fatalf("expected 2 rows on retry, got %d", len(rowsRetry))
	}
	for _, id := range ids {
		if exportRowByTxn(t, rowsRetry, id).ID != exportRowByTxn(t, rows, id).ID {
			t.Fatalf("txn %d: retry returned a different row ID", id)
		}
	}
	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM exports WHERE transaction_id IN (?, ?)", id1, id2).Scan(&count); err != nil {
		t.Fatalf("count exports: %v", err)
	}
	if count != 2 {
		t.Fatalf("expected exactly 2 export rows for the batch, got %d", count)
	}

	markingNow := now + 2
	if err := MarkExporting(db, ids, markingNow); err != nil {
		t.Fatalf("MarkExporting: %v", err)
	}
	for _, id := range ids {
		var status string
		var attempts int
		var lastAttempt int64
		if err := db.QueryRow("SELECT status, attempts, last_attempt FROM exports WHERE transaction_id=?", id).Scan(&status, &attempts, &lastAttempt); err != nil {
			t.Fatalf("scan row for %d: %v", id, err)
		}
		if status != ExportStatusExporting {
			t.Fatalf("txn %d: expected EXPORTING, got %q", id, status)
		}
		if attempts != 1 {
			t.Fatalf("txn %d: expected attempts 1, got %d", id, attempts)
		}
		if lastAttempt != markingNow {
			t.Fatalf("txn %d: expected last_attempt %d, got %d", id, markingNow, lastAttempt)
		}
	}

	doneNow := now + 3
	if err := CompleteExport(context.Background(), db, ids, "file.csv", doneNow); err != nil {
		t.Fatalf("CompleteExport: %v", err)
	}
	for _, id := range ids {
		var status, destinationID string
		var exportedAt int64
		if err := db.QueryRow("SELECT status, destination_id, exported_at FROM exports WHERE transaction_id=?", id).Scan(&status, &destinationID, &exportedAt); err != nil {
			t.Fatalf("scan exported row for %d: %v", id, err)
		}
		if status != ExportStatusExported {
			t.Fatalf("txn %d: expected EXPORTED, got %q", id, status)
		}
		if destinationID != "file.csv" {
			t.Fatalf("txn %d: expected destination_id %q, got %q", id, "file.csv", destinationID)
		}
		if exportedAt != doneNow {
			t.Fatalf("txn %d: expected exported_at %d, got %d", id, doneNow, exportedAt)
		}
		if got := txnExportedAt(t, db, id); got == nil || *got != doneNow {
			t.Fatalf("txn %d: transactions.exported_at = %v, want %d", id, got, doneNow)
		}
	}
	if got := txnExportedAt(t, db, other); got != nil {
		t.Fatalf("expected other transaction exported_at to stay unset, got %d", *got)
	}
}

func TestFailExportLeavesRowsReexportable(t *testing.T) {
	db := setupExportTestDB(t)
	id1 := insertExportTestTxn(t, db, "a")
	id2 := insertExportTestTxn(t, db, "b")
	ids := []int64{id1, id2}
	now := time.Now().UnixMilli()

	if _, err := CreateExportRows(db, ids, DestinationWealthfolioCSV, now); err != nil {
		t.Fatalf("CreateExportRows: %v", err)
	}
	if err := MarkExporting(db, ids, now+1); err != nil {
		t.Fatalf("MarkExporting: %v", err)
	}
	failNow := now + 2
	if err := FailExport(db, ids, "boom", failNow); err != nil {
		t.Fatalf("FailExport: %v", err)
	}
	for _, id := range ids {
		var status, errMsg string
		var updatedAt int64
		if err := db.QueryRow("SELECT status, error, updated_at FROM exports WHERE transaction_id=?", id).Scan(&status, &errMsg, &updatedAt); err != nil {
			t.Fatalf("scan row for %d: %v", id, err)
		}
		if status != ExportStatusFailed {
			t.Fatalf("txn %d: expected FAILED, got %q", id, status)
		}
		if errMsg != "boom" {
			t.Fatalf("txn %d: expected error %q, got %q", id, "boom", errMsg)
		}
		if updatedAt != failNow {
			t.Fatalf("txn %d: expected updated_at %d, got %d", id, failNow, updatedAt)
		}
		if got := txnExportedAt(t, db, id); got != nil {
			t.Fatalf("txn %d: transactions.exported_at should be unset, got %d", id, *got)
		}
	}
}

func TestResetStaleExporting(t *testing.T) {
	db := setupExportTestDB(t)
	id1 := insertExportTestTxn(t, db, "a")
	id2 := insertExportTestTxn(t, db, "b")
	now := time.Now().UnixMilli()

	if _, err := CreateExportRows(db, []int64{id1, id2}, DestinationWealthfolioCSV, now); err != nil {
		t.Fatalf("CreateExportRows: %v", err)
	}
	if _, err := db.Exec("UPDATE exports SET status='EXPORTING', attempts=2 WHERE transaction_id IN (?, ?)", id1, id2); err != nil {
		t.Fatalf("mark EXPORTING: %v", err)
	}
	// A row for a different destination must be left alone.
	id3 := insertExportTestTxn(t, db, "c")
	if _, err := db.Exec("INSERT INTO exports(transaction_id, destination, status, attempts, created_at, updated_at) VALUES (?, 'other', 'EXPORTING', 1, ?, ?)", id3, now, now); err != nil {
		t.Fatalf("insert other-destination row: %v", err)
	}

	if err := ResetStaleExporting(db, DestinationWealthfolioCSV); err != nil {
		t.Fatalf("ResetStaleExporting: %v", err)
	}
	for _, id := range []int64{id1, id2} {
		var status string
		var attempts int
		if err := db.QueryRow("SELECT status, attempts FROM exports WHERE transaction_id=? AND destination=?", id, DestinationWealthfolioCSV).Scan(&status, &attempts); err != nil {
			t.Fatalf("scan row for %d: %v", id, err)
		}
		if status != ExportStatusPending {
			t.Fatalf("txn %d: expected PENDING, got %q", id, status)
		}
		if attempts != 2 {
			t.Fatalf("txn %d: expected attempts preserved at 2, got %d", id, attempts)
		}
	}
	var otherStatus string
	if err := db.QueryRow("SELECT status FROM exports WHERE transaction_id=? AND destination='other'", id3).Scan(&otherStatus); err != nil {
		t.Fatalf("scan other row: %v", err)
	}
	if otherStatus != ExportStatusExporting {
		t.Fatalf("expected other destination row to stay EXPORTING, got %q", otherStatus)
	}
}

func TestCreateSyncRunAndFinish(t *testing.T) {
	db := setupExportTestDB(t)
	now := time.Now().UnixMilli()

	id, err := CreateSyncRun(db, "okx", now)
	if err != nil {
		t.Fatalf("CreateSyncRun: %v", err)
	}
	if id <= 0 {
		t.Fatalf("expected positive sync run id, got %d", id)
	}
	var source, status string
	var startedAt int64
	if err := db.QueryRow("SELECT source, status, started_at FROM sync_runs WHERE id=?", id).Scan(&source, &status, &startedAt); err != nil {
		t.Fatalf("scan sync run: %v", err)
	}
	if source != "okx" {
		t.Fatalf("expected source %q, got %q", "okx", source)
	}
	if status != SyncRunStatusRunning {
		t.Fatalf("expected RUNNING, got %q", status)
	}
	if startedAt != now {
		t.Fatalf("expected started_at %d, got %d", now, startedAt)
	}

	finishedAt := now + 5
	if err := FinishSyncRun(db, id, SyncRunStatusSuccess, 3, 1, 0, "", finishedAt); err != nil {
		t.Fatalf("FinishSyncRun: %v", err)
	}
	var newCount, duplicates, errCount int
	var finishStatus, errMsg string
	if err := db.QueryRow("SELECT status, new_count, duplicates, errors, error, finished_at FROM sync_runs WHERE id=?", id).Scan(&finishStatus, &newCount, &duplicates, &errCount, &errMsg, &finishedAt); err != nil {
		t.Fatalf("scan finished sync run: %v", err)
	}
	if finishStatus != SyncRunStatusSuccess {
		t.Fatalf("expected SUCCESS, got %q", finishStatus)
	}
	if newCount != 3 || duplicates != 1 || errCount != 0 {
		t.Fatalf("unexpected counts: new=%d dup=%d err=%d", newCount, duplicates, errCount)
	}
	if errMsg != "" {
		t.Fatalf("expected empty error message, got %q", errMsg)
	}
	if finishedAt != now+5 {
		t.Fatalf("expected finished_at %d, got %d", now+5, finishedAt)
	}
}

func TestCompleteExportRespectsCancelledContext(t *testing.T) {
	// A cancelled context must abort CompleteExport before anything is
	// committed: rows stay PENDING and transactions stay unexported.
	db := setupExportTestDB(t)
	id := insertExportTestTxn(t, db, "cancelled-ctx")
	ids := []int64{id}
	now := time.Now().UnixMilli()

	if _, err := CreateExportRows(db, ids, DestinationWealthfolioCSV, now); err != nil {
		t.Fatalf("CreateExportRows: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := CompleteExport(ctx, db, ids, "file.csv", now+1); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	var status string
	if err := db.QueryRow("SELECT status FROM exports WHERE transaction_id=?", id).Scan(&status); err != nil {
		t.Fatalf("scan status: %v", err)
	}
	if status != ExportStatusPending {
		t.Fatalf("expected PENDING after cancelled CompleteExport, got %q", status)
	}
	if got := txnExportedAt(t, db, id); got != nil {
		t.Fatalf("expected transactions.exported_at to stay NULL, got %d", *got)
	}
}
