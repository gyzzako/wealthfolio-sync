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
	txns, skipped, err := GetUnexportedTransactions(db)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if len(txns) != 0 || len(skipped) != 0 {
		t.Fatalf("expected 0 txns and 0 skipped, got %d/%d", len(txns), len(skipped))
	}
}

func TestGetUnexportedTransactionsSkipsCorruptFields(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	qty := decimal.RequireFromString("1")
	amount := decimal.RequireFromString("50")
	insert := func(externalID string) int64 {
		t.Helper()
		if _, err := InsertTransaction(db, models.Transaction{
			Source: "test", Account: "acc", ExternalID: externalID, Type: models.TxTypeBuy,
			Asset: "BTC", Quantity: qty, QuoteCurrency: "USD", Price: qty, Amount: amount,
			AmountCurrency: "USD", Fee: decimal.Zero, FeeCurrency: "USD", Timestamp: 1234567890,
		}); err != nil {
			t.Fatalf("insert %s: %v", externalID, err)
		}
		var id int64
		if err := db.QueryRow("SELECT id FROM transactions WHERE external_id=?", externalID).Scan(&id); err != nil {
			t.Fatalf("scan id: %v", err)
		}
		return id
	}
	cleanID := insert("clean")
	corruptID := insert("corrupt")
	emptyID := insert("empty-fields")

	// Simulate rows corrupted outside the app's write path.
	if _, err := db.Exec("UPDATE transactions SET amount='not-a-number', fee='also-bad' WHERE id=?", corruptID); err != nil {
		t.Fatalf("corrupt: %v", err)
	}
	if _, err := db.Exec("UPDATE transactions SET quantity='', price='', amount='', fee='' WHERE id=?", emptyID); err != nil {
		t.Fatalf("empty: %v", err)
	}

	txns, skipped, err := GetUnexportedTransactions(db)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if len(txns) != 2 {
		t.Fatalf("expected 2 clean txns, got %d", len(txns))
	}
	ids := map[int64]bool{}
	for _, txn := range txns {
		ids[txn.ID] = true
	}
	if !ids[cleanID] || !ids[emptyID] {
		t.Errorf("clean and empty-field txns must be returned, got ids %v", ids)
	}
	if ids[corruptID] {
		t.Error("corrupt txn must not be returned")
	}
	if len(skipped) != 2 {
		t.Fatalf("expected 2 skipped fields (amount + fee), got %d: %+v", len(skipped), skipped)
	}
	byField := map[string]SkippedTransaction{}
	for _, s := range skipped {
		if s.ID != corruptID {
			t.Errorf("skip %s belongs to the wrong transaction", s.Field)
		}
		byField[s.Field] = s
	}
	if s, ok := byField["amount"]; !ok || s.Value != "not-a-number" || s.Err == nil {
		t.Errorf("amount skip missing or malformed: %+v", byField["amount"])
	}
	if s, ok := byField["fee"]; !ok || s.Value != "also-bad" || s.Err == nil {
		t.Errorf("fee skip missing or malformed: %+v", byField["fee"])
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
