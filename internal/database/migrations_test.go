package database

import (
	"context"
	"database/sql"
	"errors"
	"testing"
)

// TestEmptyRegistryCreatesNoBookkeeping: the baseline schema is idempotent
// and always runs; with no versioned steps registered, Migrate must not
// leave a dead schema_migrations table behind.
func TestEmptyRegistryCreatesNoBookkeeping(t *testing.T) {
	db := setupExportTestDB(t)

	var name string
	err := db.QueryRowContext(context.Background(),
		`SELECT name FROM sqlite_master WHERE type='table' AND name='schema_migrations'`).Scan(&name)
	if err == nil {
		t.Error("schema_migrations must not exist while the registry is empty")
	}
}

// TestMigrationStepsRunOnceInVersionOrder: steps apply in ascending
// version order (registry order is irrelevant) and are skipped on re-run.
func TestMigrationStepsRunOnceInVersionOrder(t *testing.T) {
	db := setupExportTestDB(t)
	ctx := context.Background()

	var order []int
	migrationSteps = []migration{
		{version: 901, name: "second", apply: func(ctx context.Context, tx *sql.Tx) error {
			order = append(order, 901)
			_, err := tx.ExecContext(ctx, `CREATE TABLE marker_901 (x INTEGER)`)
			return err
		}},
		{version: 900, name: "first", apply: func(ctx context.Context, tx *sql.Tx) error {
			order = append(order, 900)
			_, err := tx.ExecContext(ctx, `CREATE TABLE marker_900 (x INTEGER)`)
			return err
		}},
	}
	t.Cleanup(func() { migrationSteps = nil })

	if err := applyMigrationSteps(ctx, db); err != nil {
		t.Fatalf("apply: %v", err)
	}
	if len(order) != 2 || order[0] != 900 || order[1] != 901 {
		t.Errorf("expected versions 900 then 901, got %v", order)
	}

	var recorded int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM schema_migrations`).Scan(&recorded); err != nil {
		t.Fatalf("schema_migrations: %v", err)
	}
	if recorded != 2 {
		t.Errorf("expected 2 recorded steps, got %d", recorded)
	}

	// Re-run: nothing re-applies.
	if err := applyMigrationSteps(ctx, db); err != nil {
		t.Fatalf("re-apply: %v", err)
	}
	if len(order) != 2 {
		t.Errorf("steps must not re-run; ran %d times total", len(order))
	}
}

// TestMigrationStepFailureRollsBackAndRetries: a failing step is not
// recorded and its transaction rolls back (the marker table must not
// survive); the next run retries and succeeds.
func TestMigrationStepFailureRollsBackAndRetries(t *testing.T) {
	db := setupExportTestDB(t)
	ctx := context.Background()

	calls := 0
	migrationSteps = []migration{
		{version: 900, name: "flaky", apply: func(ctx context.Context, tx *sql.Tx) error {
			calls++
			if _, err := tx.ExecContext(ctx, `CREATE TABLE marker_flaky (x INTEGER)`); err != nil {
				return err
			}
			if calls == 1 {
				return errors.New("boom")
			}
			return nil
		}},
	}
	t.Cleanup(func() { migrationSteps = nil })

	if err := applyMigrationSteps(ctx, db); err == nil {
		t.Fatal("expected the failing step to surface an error")
	}

	var recorded int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM schema_migrations`).Scan(&recorded); err != nil {
		t.Fatalf("schema_migrations: %v", err)
	}
	if recorded != 0 {
		t.Errorf("failed step must not be recorded, got %d rows", recorded)
	}
	var x int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM marker_flaky`).Scan(&x); err == nil {
		t.Error("failed step's table must be rolled back")
	}

	if err := applyMigrationSteps(ctx, db); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if calls != 2 {
		t.Errorf("expected retry to run the step, calls=%d", calls)
	}
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM schema_migrations`).Scan(&recorded); err != nil {
		t.Fatalf("schema_migrations: %v", err)
	}
	if recorded != 1 {
		t.Errorf("expected 1 recorded step after retry, got %d", recorded)
	}
}
