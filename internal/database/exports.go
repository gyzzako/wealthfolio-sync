package database

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// DestinationWealthfolioCSV is the export destination name for the CSV exporter.
const DestinationWealthfolioCSV = "wealthfolio-csv"

// Export status values (PENDING -> EXPORTING -> EXPORTED | FAILED).
const (
	ExportStatusPending   = "PENDING"
	ExportStatusExporting = "EXPORTING"
	ExportStatusExported  = "EXPORTED"
	ExportStatusFailed    = "FAILED"
)

// Sync-run status values (RUNNING -> SUCCESS | FAILURE).
const (
	SyncRunStatusRunning = "RUNNING"
	SyncRunStatusSuccess = "SUCCESS"
	SyncRunStatusFailure = "FAILURE"
)

// ExportRow is one per-transaction export record.
type ExportRow struct {
	ID            int64
	TransactionID int64
	Destination   string
	DestinationID string
	Status        string
	Attempts      int
	LastAttempt   int64
	ExportedAt    int64
	Error         string
	CreatedAt     int64
	UpdatedAt     int64
}

// ResetStaleExporting resets EXPORTING rows for the given destination back to
// PENDING (a crash leaves rows here). Attempts are preserved.
func ResetStaleExporting(db *DB, destination string) error {
	_, err := db.Exec(
		`UPDATE exports SET status=?, updated_at=? WHERE status=? AND destination=?`,
		ExportStatusPending, time.Now().UnixMilli(), ExportStatusExporting, destination,
	)
	return err
}

// CreateExportRows inserts a PENDING export row per transaction id (or no-ops
// for rows that already exist — the retry path reuses them) and returns the
// created-or-existing rows in the order of transactionIDs.
func CreateExportRows(db *DB, transactionIDs []int64, destination string, now int64) ([]ExportRow, error) {
	for _, id := range transactionIDs {
		if _, err := db.Exec(
			`INSERT INTO exports(transaction_id, destination, destination_id, status, attempts, last_attempt, exported_at, error, created_at, updated_at) VALUES (?, ?, '', 'PENDING', 0, 0, NULL, NULL, ?, ?) ON CONFLICT(transaction_id, destination) DO NOTHING`,
			id, destination, now, now,
		); err != nil {
			return nil, err
		}
	}

	rows := make([]ExportRow, 0, len(transactionIDs))
	for _, id := range transactionIDs {
		var r ExportRow
		err := db.QueryRow(
			`SELECT id, transaction_id, destination, COALESCE(destination_id, ''), status, attempts, COALESCE(last_attempt, 0), COALESCE(exported_at, 0), COALESCE(error, ''), created_at, updated_at FROM exports WHERE transaction_id=? AND destination=?`,
			id, destination,
		).Scan(&r.ID, &r.TransactionID, &r.Destination, &r.DestinationID, &r.Status, &r.Attempts, &r.LastAttempt, &r.ExportedAt, &r.Error, &r.CreatedAt, &r.UpdatedAt)
		if err != nil {
			return nil, err
		}
		rows = append(rows, r)
	}
	return rows, nil
}

// MarkExporting flips the given rows to EXPORTING, incrementing attempts and
// recording last_attempt.
func MarkExporting(db *DB, txnIDs []int64, now int64) error {
	if len(txnIDs) == 0 {
		return nil
	}
	placeholders := make([]string, 0, len(txnIDs))
	args := make([]interface{}, 0, len(txnIDs)+3)
	args = append(args, ExportStatusExporting, now, now)
	for _, id := range txnIDs {
		placeholders = append(placeholders, "?")
		args = append(args, id)
	}
	_, err := db.Exec(
		fmt.Sprintf(`UPDATE exports SET status=?, attempts=attempts+1, last_attempt=?, updated_at=? WHERE transaction_id IN (%s)`, strings.Join(placeholders, ",")),
		args...,
	)
	return err
}

// CompleteExport in ONE transaction flips the given rows to EXPORTED (with the
// destination ID = CSV filename, exported_at) and sets transactions.exported_at.
// The context bounds the transaction: a cancelled context aborts it before
// anything is committed.
func CompleteExport(ctx context.Context, db *DB, txnIDs []int64, destinationID string, now int64) error {
	if len(txnIDs) == 0 {
		return nil
	}
	tx, err := db.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	placeholders := make([]string, 0, len(txnIDs))
	args := make([]interface{}, 0, len(txnIDs)+4)
	args = append(args, ExportStatusExported, destinationID, now, now)
	for _, id := range txnIDs {
		placeholders = append(placeholders, "?")
		args = append(args, id)
	}
	if _, err := tx.Exec(
		fmt.Sprintf(`UPDATE exports SET status=?, destination_id=?, exported_at=?, updated_at=? WHERE transaction_id IN (%s)`, strings.Join(placeholders, ",")),
		args...,
	); err != nil {
		return err
	}
	txnArgs := make([]interface{}, 0, len(txnIDs)+1)
	txnArgs = append(txnArgs, now)
	for _, id := range txnIDs {
		txnArgs = append(txnArgs, id)
	}
	if _, err := tx.Exec(
		fmt.Sprintf(`UPDATE transactions SET exported_at=? WHERE id IN (%s)`, strings.Join(placeholders, ",")),
		txnArgs...,
	); err != nil {
		return err
	}
	return tx.Commit()
}

// FailExport marks the given rows FAILED with the error message; rows stay
// re-exportable on a later run.
func FailExport(db *DB, txnIDs []int64, errorMsg string, now int64) error {
	if len(txnIDs) == 0 {
		return nil
	}
	placeholders := make([]string, 0, len(txnIDs))
	args := make([]interface{}, 0, len(txnIDs)+3)
	args = append(args, ExportStatusFailed, errorMsg, now)
	for _, id := range txnIDs {
		placeholders = append(placeholders, "?")
		args = append(args, id)
	}
	_, err := db.Exec(
		fmt.Sprintf(`UPDATE exports SET status=?, error=?, updated_at=? WHERE transaction_id IN (%s)`, strings.Join(placeholders, ",")),
		args...,
	)
	return err
}

// CreateSyncRun inserts a RUNNING sync_runs row and returns its id.
func CreateSyncRun(db *DB, source string, now int64) (int64, error) {
	res, err := db.Exec(
		`INSERT INTO sync_runs(source, started_at, status, new_count, duplicates, errors) VALUES (?, ?, ?, 0, 0, 0)`,
		source, now, SyncRunStatusRunning,
	)
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

// FinishSyncRun marks the run finished with its status, counts and error text.
func FinishSyncRun(db *DB, id int64, status string, newCount, duplicates, errors int, errMsg string, finishedAt int64) error {
	_, err := db.Exec(
		`UPDATE sync_runs SET status=?, new_count=?, duplicates=?, errors=?, error=?, finished_at=? WHERE id=?`,
		status, newCount, duplicates, errors, errMsg, finishedAt, id,
	)
	return err
}
