package database

import (
	"github.com/example/wealthfolio-sync/internal/models"
	"github.com/shopspring/decimal"
	"testing"
	"time"
)

func TestGetUnexportedTransactionsEmpty(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	txns, err := GetUnexportedTransactions(db)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if len(txns) != 0 {
		t.Fatalf("expected 0 txns, got %d", len(txns))
	}
}

func TestMarkTransactionsExported(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	// Insert a dummy transaction
	qty, _ := decimal.NewFromString("1")
	price, _ := decimal.NewFromString("50000")
	amount, _ := decimal.NewFromString("50000")
	fee, _ := decimal.NewFromString("0")
	txn := models.Transaction{Source: "test", Account: "acc", ExternalID: "id", Type: models.TxTypeBuy, Asset: "BTC", Quantity: qty, QuoteCurrency: "USD", Price: price, Amount: amount, Fee: fee, FeeCurrency: "USD", Timestamp: 1234567890}
	if _, err := InsertTransaction(db, txn); err != nil {
		t.Fatalf("insert: %v", err)
	}
	// Get the inserted ID
	var id int64
	err = db.QueryRow("SELECT id FROM transactions WHERE external_id=?", "id").Scan(&id)
	if err != nil {
		t.Fatalf("scan id: %v", err)
	}
	if err := MarkTransactionsExported(db, []int64{id}, time.Now().UnixMilli()); err != nil {
		t.Fatalf("mark: %v", err)
	}
	// Verify exported_at set
	var exportedAt int64
	err = db.QueryRow("SELECT exported_at FROM transactions WHERE id=?", id).Scan(&exportedAt)
	if err != nil {
		t.Fatalf("scan exported_at: %v", err)
	}
	if exportedAt == 0 {
		t.Fatalf("exported_at not set")
	}
}
