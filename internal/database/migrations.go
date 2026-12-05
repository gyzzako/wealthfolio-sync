package database

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"time"
)

// Versioned one-time migrations.
//
// Migrate's baseline DDL is idempotent and always runs; it is deliberately
// not versioned — gating it would lose the self-healing property (a half-
// created schema repairs itself on the next start). This registry is for
// transformations that must run exactly once, in order: data backfills,
// column drops, anything that is not a no-op when replayed.
//
// Append new steps to migrationSteps; never edit or reorder a published
// step. A step's version is its permanent identity — the row in
// schema_migrations is what makes it skip on later runs.

type migration struct {
	version int
	name    string
	apply   func(ctx context.Context, tx *sql.Tx) error
}

// migrationSteps is the append-only registry of once-only migrations.
var migrationSteps []migration

// applyMigrationSteps applies every registry step whose version is not yet
// recorded in schema_migrations, in ascending version order, each in its
// own transaction. A failed step rolls back and is not recorded, so it
// retries on the next run. With an empty registry nothing happens and the
// bookkeeping table is not created.
func applyMigrationSteps(ctx context.Context, db *DB) error {
	if len(migrationSteps) == 0 {
		return nil
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version INTEGER PRIMARY KEY,
		name TEXT NOT NULL,
		applied_at INTEGER NOT NULL
	);`); err != nil {
		return fmt.Errorf("schema_migrations: %w", err)
	}

	var current int64
	if err := db.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(version), 0) FROM schema_migrations`).Scan(&current); err != nil {
		return fmt.Errorf("schema_migrations: %w", err)
	}

	steps := make([]migration, len(migrationSteps))
	copy(steps, migrationSteps)
	sort.Slice(steps, func(i, j int) bool { return steps[i].version < steps[j].version })

	for _, step := range steps {
		if int64(step.version) <= current {
			continue
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("migration %d (%s): %w", step.version, step.name, err)
		}
		if err := step.apply(ctx, tx); err != nil {
			tx.Rollback()
			return fmt.Errorf("migration %d (%s): %w", step.version, step.name, err)
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?)`,
			step.version, step.name, time.Now().UnixMilli()); err != nil {
			tx.Rollback()
			return fmt.Errorf("migration %d (%s): record: %w", step.version, step.name, err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("migration %d (%s): commit: %w", step.version, step.name, err)
		}
	}
	return nil
}
