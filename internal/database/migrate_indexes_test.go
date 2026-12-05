package database

import (
	"fmt"
	"strings"
	"testing"
)

func explainPlan(t *testing.T, db *DB, query string) string {
	t.Helper()
	rows, err := db.Query("EXPLAIN QUERY PLAN " + query)
	if err != nil {
		t.Fatalf("explain %q: %v", query, err)
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		cols, _ := rows.Columns()
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("scan plan: %v", err)
		}
		for _, v := range vals {
			b.WriteString(fmt.Sprint(v))
			b.WriteByte(' ')
		}
		b.WriteByte('\n')
	}
	return b.String()
}

func TestMigrateCreatesIndexes(t *testing.T) {
	db := setupExportTestDB(t)
	// Migrate runs on every startup; a second run must be a no-op.
	if err := Migrate(db); err != nil {
		t.Fatalf("second Migrate: %v", err)
	}
	for _, name := range []string{"idx_transactions_exported_at", "idx_sync_runs_source_id"} {
		var n int
		if err := db.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name=?", name).Scan(&n); err != nil {
			t.Fatalf("sqlite_master: %v", err)
		}
		if n != 1 {
			t.Errorf("index %s missing after Migrate", name)
		}
	}
}

func TestExportedAtIndexIsUsed(t *testing.T) {
	db := setupExportTestDB(t)
	// The exporter's every-cycle query and /status's exported count filter on
	// exported_at; the planner must use the index rather than scan.
	unexported := explainPlan(t, db, `SELECT id FROM transactions WHERE exported_at IS NULL OR exported_at = 0`)
	if !strings.Contains(unexported, "idx_transactions_exported_at") {
		t.Errorf("unexported query does not use idx_transactions_exported_at:\n%s", unexported)
	}
	exported := explainPlan(t, db, `SELECT COUNT(*) FROM transactions WHERE exported_at IS NOT NULL AND exported_at > 0`)
	if !strings.Contains(exported, "idx_transactions_exported_at") {
		t.Errorf("exported count does not use idx_transactions_exported_at:\n%s", exported)
	}
}

func TestLatestSyncRunSubqueryUsesIndex(t *testing.T) {
	db := setupExportTestDB(t)
	// /status resolves the latest run per source with
	// MAX(id) WHERE source = ...; sync_runs grows one row per cycle per
	// source, so this must not degrade into a full scan per source.
	plan := explainPlan(t, db, `SELECT MAX(id) FROM sync_runs WHERE source = 'okx'`)
	if !strings.Contains(plan, "idx_sync_runs_source_id") {
		t.Errorf("latest-run subquery does not use idx_sync_runs_source_id:\n%s", plan)
	}
}
