package database

import (
	"fmt"
	"testing"
	"time"
)

// TestCreateExportRowsContract pins the documented contract of
// CreateExportRows — result order follows transactionIDs, duplicate input
// ids duplicate in the output, the retry path reuses existing rows — so
// the batching implementation cannot drift from it. Written before the
// refactor: it passes against the per-row loop and must keep passing.
func TestCreateExportRowsContract(t *testing.T) {
	db := setupExportTestDB(t)

	// Seed 120 transactions (>2 chunks at 50 rows per statement).
	ids := make([]int64, 0, 120)
	for i := 0; i < 120; i++ {
		ids = append(ids, insertExportTestTxn(t, db, fmt.Sprintf("ext-%03d", i)))
	}
	// Duplicate input ids must appear duplicated in the output.
	input := append(append([]int64{}, ids...), ids[0], ids[7])

	now := time.Now().UTC().UnixMilli()
	rows, err := CreateExportRows(db, input, DestinationWealthfolioCSV, now)
	if err != nil {
		t.Fatalf("CreateExportRows: %v", err)
	}
	if len(rows) != len(input) {
		t.Fatalf("got %d rows, want %d", len(rows), len(input))
	}
	for i, id := range input {
		if rows[i].TransactionID != id {
			t.Errorf("row %d: transaction_id = %d, want %d (order contract)", i, rows[i].TransactionID, id)
		}
		if rows[i].Status != ExportStatusPending {
			t.Errorf("row %d: status = %q, want %q", i, rows[i].Status, ExportStatusPending)
		}
		if rows[i].Destination != DestinationWealthfolioCSV {
			t.Errorf("row %d: destination = %q, want %q", i, rows[i].Destination, DestinationWealthfolioCSV)
		}
	}

	// Retry path: calling again must no-op existing rows (ON CONFLICT),
	// preserving id and created_at — and return the same contract.
	first := rows[0]
	rows2, err := CreateExportRows(db, input, DestinationWealthfolioCSV, now+1000)
	if err != nil {
		t.Fatalf("second CreateExportRows: %v", err)
	}
	if len(rows2) != len(input) {
		t.Fatalf("second call: got %d rows, want %d", len(rows2), len(input))
	}
	if rows2[0].ID != first.ID || rows2[0].CreatedAt != first.CreatedAt {
		t.Errorf("retry path changed a row: first %+v, second %+v", first, rows2[0])
	}

	// Empty input: no rows, no error, no query failure.
	empty, err := CreateExportRows(db, nil, DestinationWealthfolioCSV, now)
	if err != nil {
		t.Errorf("empty input: err = %v", err)
	}
	if len(empty) != 0 {
		t.Errorf("empty input: got %d rows, want 0", len(empty))
	}
}
