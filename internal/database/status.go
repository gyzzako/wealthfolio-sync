package database

import (
	"fmt"
	"time"
)

// SourceStatus is the last persisted sync state for one source.
type SourceStatus struct {
	Source        string
	LastSync      int64 // epoch ms, 0 when never synced
	LastTimestamp int64 // epoch ms of the newest source record seen, 0 when none
	LastError     string
}

// LatestRun is the most recent sync_runs row for one source. FinishedAt is 0
// while the run is still in progress.
type LatestRun struct {
	Source     string
	Status     string
	NewCount   int
	Duplicates int
	Errors     int
	StartedAt  int64
	FinishedAt int64
	Error      string
}

// Status aggregates everything GET /status exposes about the service.
type Status struct {
	Sources              []SourceStatus
	Runs                 []LatestRun // most recent sync_runs row per source
	TransactionsTotal    int
	TransactionsExported int
	Exports              map[string]int // per status: PENDING/EXPORTING/EXPORTED/FAILED
	LastExportAt         int64          // epoch ms of the latest successful export, 0 when none
	ImportFileTotal      int
	ImportFiles          map[string]int // per status: processed/partial/...
}

// GetStatus reads all status data in one pass. Rows are returned in stable
// (source-sorted) order so output is deterministic.
func GetStatus(db *DB) (*Status, error) {
	s := &Status{
		Exports:     map[string]int{},
		ImportFiles: map[string]int{},
	}

	// Per-source last-sync state.
	rows, err := db.Query(`SELECT source, last_sync, last_timestamp, COALESCE(last_error, '') FROM sync_states ORDER BY source`)
	if err != nil {
		return nil, fmt.Errorf("query sync states: %w", err)
	}
	for rows.Next() {
		var st SourceStatus
		if err := rows.Scan(&st.Source, &st.LastSync, &st.LastTimestamp, &st.LastError); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan sync state: %w", err)
		}
		s.Sources = append(s.Sources, st)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("iterate sync states: %w", err)
	}
	rows.Close()

	// Latest sync run per source. The outer alias is load-bearing: without
	// it, SQLite binds sync_runs.source inside the subquery to the
	// subquery's own table, making the subquery uncorrelated and collapsing
	// the result to a single source.
	rows2, err := db.Query(`SELECT source, status, new_count, duplicates, errors, started_at, COALESCE(finished_at, 0), COALESCE(error, '')
		FROM sync_runs o
		WHERE o.id = (SELECT MAX(id) FROM sync_runs WHERE source = o.source)
		ORDER BY source`)
	if err != nil {
		return nil, fmt.Errorf("query sync runs: %w", err)
	}
	for rows2.Next() {
		var r LatestRun
		if err := rows2.Scan(&r.Source, &r.Status, &r.NewCount, &r.Duplicates, &r.Errors, &r.StartedAt, &r.FinishedAt, &r.Error); err != nil {
			rows2.Close()
			return nil, fmt.Errorf("scan sync run: %w", err)
		}
		s.Runs = append(s.Runs, r)
	}
	if err := rows2.Err(); err != nil {
		rows2.Close()
		return nil, fmt.Errorf("iterate sync runs: %w", err)
	}
	rows2.Close()

	// Transaction counts.
	if err := db.QueryRow(`SELECT COUNT(*) FROM transactions`).Scan(&s.TransactionsTotal); err != nil {
		return nil, fmt.Errorf("count transactions: %w", err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM transactions WHERE exported_at IS NOT NULL AND exported_at > 0`).Scan(&s.TransactionsExported); err != nil {
		return nil, fmt.Errorf("count exported transactions: %w", err)
	}

	// Export rows per status.
	rows3, err := db.Query(`SELECT status, COUNT(*) FROM exports GROUP BY status`)
	if err != nil {
		return nil, fmt.Errorf("count exports: %w", err)
	}
	for rows3.Next() {
		var status string
		var n int
		if err := rows3.Scan(&status, &n); err != nil {
			rows3.Close()
			return nil, fmt.Errorf("scan export count: %w", err)
		}
		s.Exports[status] = n
	}
	if err := rows3.Err(); err != nil {
		rows3.Close()
		return nil, fmt.Errorf("iterate exports: %w", err)
	}
	rows3.Close()

	// Latest successful export time.
	if err := db.QueryRow(`SELECT COALESCE(MAX(exported_at), 0) FROM exports`).Scan(&s.LastExportAt); err != nil {
		return nil, fmt.Errorf("query last export time: %w", err)
	}

	// Trade Republic import-file records.
	rows4, err := db.Query(`SELECT status, COUNT(*) FROM import_files GROUP BY status`)
	if err != nil {
		return nil, fmt.Errorf("count import files: %w", err)
	}
	for rows4.Next() {
		var status string
		var n int
		if err := rows4.Scan(&status, &n); err != nil {
			rows4.Close()
			return nil, fmt.Errorf("scan import file count: %w", err)
		}
		s.ImportFiles[status] = n
		s.ImportFileTotal += n
	}
	if err := rows4.Err(); err != nil {
		rows4.Close()
		return nil, fmt.Errorf("iterate import files: %w", err)
	}
	rows4.Close()

	return s, nil
}

// FormatISO renders an epoch-ms timestamp as UTC ISO-8601, or "" when it is 0.
func FormatISO(ts int64) string {
	if ts <= 0 {
		return ""
	}
	return time.UnixMilli(ts).UTC().Format(time.RFC3339)
}
