package database

import (
	"os"
	"testing"

	"github.com/shopspring/decimal"

	"github.com/gyzzako/wealthfolio-sync/internal/connectors"
	"github.com/gyzzako/wealthfolio-sync/internal/models"
)

func TestMigrate(t *testing.T) {
	db, err := Open("test.db")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer os.Remove("test.db")
	defer db.Close()

	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
}

func TestSyncStateRoundTrip(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	in := connectors.SyncState{
		Source:        "okx",
		LastSync:      111,
		LastTimestamp: 222,
		Cursor:        "abc",
		LastError:     "boom",
	}
	if err := UpsertSyncState(db, in); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	got, err := GetSyncState(db, "okx")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Source != "okx" || got.LastSync != 111 || got.LastTimestamp != 222 || got.Cursor != "abc" || got.LastError != "boom" {
		t.Fatalf("unexpected sync state: %+v", got)
	}

	// Clear the error; other fields must survive.
	in.LastError = ""
	if err := UpsertSyncState(db, in); err != nil {
		t.Fatalf("clear upsert: %v", err)
	}
	got, err = GetSyncState(db, "okx")
	if err != nil {
		t.Fatalf("get after clear: %v", err)
	}
	if got.LastError != "" {
		t.Fatalf("expected last_error to be cleared, got %q", got.LastError)
	}
	if got.LastSync != 111 || got.LastTimestamp != 222 || got.Cursor != "abc" {
		t.Fatalf("expected other fields to survive the clear, got %+v", got)
	}
}

func TestMigrateAddsLastErrorToLegacySyncStates(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	// Simulate a database created before last_error existed.
	if _, err := db.Exec(`CREATE TABLE sync_states (source TEXT PRIMARY KEY, last_sync INTEGER, last_timestamp INTEGER, cursor TEXT)`); err != nil {
		t.Fatalf("create legacy table: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO sync_states(source,last_sync,last_timestamp,cursor) VALUES('okx', 111, 222, 'abc')`); err != nil {
		t.Fatalf("insert legacy row: %v", err)
	}
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	got, err := GetSyncState(db, "okx")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Source != "okx" || got.LastSync != 111 || got.LastTimestamp != 222 || got.Cursor != "abc" {
		t.Fatalf("legacy row not preserved: %+v", got)
	}
	if got.LastError != "" {
		t.Fatalf("expected empty last_error on legacy row, got %q", got.LastError)
	}
}

func TestTransactionExists(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	txn := models.Transaction{
		Source:     "okx",
		Account:    "acc-1",
		ExternalID: "ext-1",
		Type:       models.TxTypeBuy,
		Asset:      "BTC",
		Quantity:   decimal.New(1, 0),
		Timestamp:  1,
		CreatedAt:  1,
		UpdatedAt:  1,
	}

	exists, err := TransactionExists(db, txn.Source, txn.Account, txn.ExternalID)
	if err != nil {
		t.Fatalf("exists: %v", err)
	}
	if exists {
		t.Fatal("expected no transaction before insert")
	}

	if _, err := InsertTransaction(db, txn); err != nil {
		t.Fatalf("insert: %v", err)
	}

	exists, err = TransactionExists(db, txn.Source, txn.Account, txn.ExternalID)
	if err != nil {
		t.Fatalf("exists: %v", err)
	}
	if !exists {
		t.Fatal("expected transaction after insert")
	}

	// Same external_id but a different account must not match.
	exists, err = TransactionExists(db, txn.Source, "acc-2", txn.ExternalID)
	if err != nil {
		t.Fatalf("exists: %v", err)
	}
	if exists {
		t.Fatal("expected no match across accounts")
	}
}
