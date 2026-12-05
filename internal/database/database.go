package database

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	_ "modernc.org/sqlite"

	"github.com/gyzzako/wealthfolio-sync/internal/connectors"
	"github.com/gyzzako/wealthfolio-sync/internal/models"
)

// DB wraps sql.DB.
type DB struct {
	*sql.DB
}

// Close closes the underlying database connection.
func (db *DB) Close() error {
	return db.DB.Close()
}

// Open connects to the SQLite database at path.
func Open(path string) (*DB, error) {
	db, err := sql.Open("sqlite", path+"?cache=shared&mode=rwc")
	if err != nil {
		return nil, err
	}
	// Set reasonable limits
	db.SetConnMaxLifetime(0)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	return &DB{db}, nil
}

// Migrate applies the minimal schema and, for legacy databases, applies
// additive migrations (column renames/additions).
func Migrate(db *DB) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}

	if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS transactions (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		source TEXT NOT NULL,
		account TEXT,
		external_id TEXT,
		type TEXT NOT NULL,
		asset TEXT,
		quantity TEXT,
		quote_currency TEXT,
		price TEXT,
		amount TEXT,
		amount_currency TEXT,
		fee TEXT,
		fee_currency TEXT,
		timestamp INTEGER,
		created_at INTEGER,
		updated_at INTEGER,
		exported_at INTEGER,
		raw_payload BLOB,
		metadata TEXT,
		UNIQUE(source, account, external_id)
	);`); err != nil {
		tx.Rollback()
		return fmt.Errorf("migration failed: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS sync_states (
		source TEXT PRIMARY KEY,
		last_sync INTEGER,
		last_timestamp INTEGER,
		cursor TEXT,
		last_error TEXT
	);`); err != nil {
		tx.Rollback()
		return fmt.Errorf("migration failed: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS exports (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		transaction_id INTEGER NOT NULL REFERENCES transactions(id),
		destination TEXT NOT NULL,
		destination_id TEXT,
		status TEXT NOT NULL DEFAULT 'PENDING',
		attempts INTEGER NOT NULL DEFAULT 0,
		last_attempt INTEGER,
		exported_at INTEGER,
		error TEXT,
		created_at INTEGER NOT NULL,
		updated_at INTEGER NOT NULL,
		UNIQUE(transaction_id, destination)
	);`); err != nil {
		tx.Rollback()
		return fmt.Errorf("migration failed: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS sync_runs (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		source TEXT NOT NULL,
		started_at INTEGER NOT NULL,
		finished_at INTEGER,
		status TEXT NOT NULL,
		new_count INTEGER NOT NULL DEFAULT 0,
		duplicates INTEGER NOT NULL DEFAULT 0,
		errors INTEGER NOT NULL DEFAULT 0,
		error TEXT
	);`); err != nil {
		tx.Rollback()
		return fmt.Errorf("migration failed: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS import_files (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		source TEXT,
		path TEXT,
		filename TEXT,
		sha256 TEXT,
		size INTEGER,
		modified_at INTEGER,
		processed_at INTEGER,
		status TEXT,
		rows_total INTEGER,
		rows_imported INTEGER,
		rows_duplicate INTEGER,
		rows_failed INTEGER,
		error TEXT
	);`); err != nil {
		tx.Rollback()
		return fmt.Errorf("migration failed: %w", err)
	}

	// Hot-path indexes. The exporter's every-cycle query and /status's
	// exported count filter on transactions.exported_at; /status's
	// latest-run-per-source subquery seeks sync_runs(source, id) —
	// sync_runs grows one row per cycle per source, so the MAX(id)
	// lookup must not degrade into a full scan. Idempotent: Migrate runs
	// on every startup.
	indexes := []string{
		`CREATE INDEX IF NOT EXISTS idx_transactions_exported_at ON transactions(exported_at)`,
		`CREATE INDEX IF NOT EXISTS idx_sync_runs_source_id ON sync_runs(source, id)`,
	}
	for _, stmt := range indexes {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			tx.Rollback()
			return fmt.Errorf("migration failed: %w", err)
		}
	}

	if err := migrateLegacySchema(ctx, tx); err != nil {
		tx.Rollback()
		return err
	}

	if err := tx.Commit(); err != nil {
		return err
	}
	// Versioned once-only migrations run after the idempotent baseline
	// (see migrations.go); each records itself in schema_migrations.
	return applyMigrationSteps(ctx, db)
}

// migrateLegacySchema renames/adds columns for databases created by older
// versions of the schema, keeping existing data intact.
func migrateLegacySchema(ctx context.Context, tx *sql.Tx) error {
	cols, err := tableColumns(ctx, tx, "transactions")
	if err != nil {
		return err
	}

	// Legacy name: quote_asset -> quote_currency.
	if contains(cols, "quote_asset") && !contains(cols, "quote_currency") {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE transactions RENAME COLUMN quote_asset TO quote_currency`); err != nil {
			return fmt.Errorf("migration failed: %w", err)
		}
		cols = replace(cols, "quote_asset", "quote_currency")
	}

	if !contains(cols, "amount_currency") {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE transactions ADD COLUMN amount_currency TEXT`); err != nil {
			return fmt.Errorf("migration failed: %w", err)
		}
	}

	if !contains(cols, "metadata") {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE transactions ADD COLUMN metadata TEXT`); err != nil {
			return fmt.Errorf("migration failed: %w", err)
		}
	}

	cols2, err := tableColumns(ctx, tx, "sync_states")
	if err != nil {
		return err
	}

	if !contains(cols2, "last_error") {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE sync_states ADD COLUMN last_error TEXT`); err != nil {
			return fmt.Errorf("migration failed: %w", err)
		}
	}

	return nil
}

func tableColumns(ctx context.Context, tx *sql.Tx, table string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `PRAGMA table_info(`+table+`)`)
	if err != nil {
		return nil, fmt.Errorf("migration failed: %w", err)
	}
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull int
		var dflt interface{}
		var pk int
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return nil, fmt.Errorf("migration failed: %w", err)
		}
		cols = append(cols, name)
	}
	return cols, rows.Err()
}

func contains(cols []string, s string) bool {
	for _, c := range cols {
		if c == s {
			return true
		}
	}
	return false
}

func replace(cols []string, old, new string) []string {
	out := make([]string, 0, len(cols))
	for _, c := range cols {
		if c == old {
			c = new
		}
		out = append(out, c)
	}
	return out
}

// GetSyncState retrieves the sync state for a source.
func GetSyncState(db *DB, source string) (connectors.SyncState, error) {
	row := db.QueryRow(`SELECT source,last_sync,last_timestamp,cursor,last_error FROM sync_states WHERE source=?`, source)
	var s connectors.SyncState
	var lastError *string
	err := row.Scan(&s.Source, &s.LastSync, &s.LastTimestamp, &s.Cursor, &lastError)
	if err != nil {
		return s, err
	}
	if lastError != nil {
		s.LastError = *lastError
	}
	return s, nil
}

// UpsertSyncState inserts or updates the sync state.
func UpsertSyncState(db *DB, s connectors.SyncState) error {
	_, err := db.Exec(`INSERT INTO sync_states(source,last_sync,last_timestamp,cursor,last_error) VALUES(?,?,?,?,?) ON CONFLICT(source) DO UPDATE SET last_sync=excluded.last_sync, last_timestamp=excluded.last_timestamp, cursor=excluded.cursor, last_error=excluded.last_error`, s.Source, s.LastSync, s.LastTimestamp, s.Cursor, s.LastError)
	return err
}

// InsertTransaction inserts a normalized transaction.
// It returns (true, nil) when the row was inserted, (false, nil) when the
// transaction already existed (duplicate), and (false, err) on failure.
// TransactionExists reports whether a transaction with the same
// (source, account, external_id) already exists. It is the read-only
// counterpart of InsertTransaction's INSERT OR IGNORE — used in dry-run
// mode where nothing may be written.
func TransactionExists(db *DB, source, account, externalID string) (bool, error) {
	var n int
	err := db.QueryRow(`SELECT COUNT(*) FROM transactions WHERE source=? AND account=? AND external_id=?`,
		source, account, externalID).Scan(&n)
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

func InsertTransaction(db *DB, txn models.Transaction) (bool, error) {
	var metadataJSON string
	if len(txn.Metadata) > 0 {
		b, err := json.Marshal(txn.Metadata)
		if err != nil {
			return false, fmt.Errorf("marshal metadata: %w", err)
		}
		metadataJSON = string(b)
	}

	res, err := db.Exec(`INSERT OR IGNORE INTO transactions(source,account,external_id,type,asset,quantity,quote_currency,price,amount,amount_currency,fee,fee_currency,timestamp,created_at,updated_at,raw_payload,metadata) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		txn.Source, txn.Account, txn.ExternalID, string(txn.Type), txn.Asset, txn.Quantity.String(), txn.QuoteCurrency, txn.Price.String(), txn.Amount.String(), txn.AmountCurrency, txn.Fee.String(), txn.FeeCurrency, txn.Timestamp, txn.CreatedAt, txn.UpdatedAt, txn.RawPayload, metadataJSON)
	if err != nil {
		return false, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected > 0, nil
}
