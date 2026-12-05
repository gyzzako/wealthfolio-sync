package database

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/shopspring/decimal"

	"github.com/gyzzako/wealthfolio-sync/internal/models"
)

// SkippedTransaction records a transaction excluded from an export batch
// because a stored decimal field could not be parsed. Value keeps the raw
// string so operators can repair the row; Err is the parse failure.
type SkippedTransaction struct {
	ID    int64
	Field string
	Value string
	Err   error
}

// GetUnexportedTransactions fetches transactions where exported_at is null or 0.
// Transactions with non-empty but unparseable decimal fields (quantity, price,
// amount, fee) are excluded and reported in skipped instead of being silently
// zeroed; empty fields are legitimate zeros and stay.
func GetUnexportedTransactions(db *DB) ([]models.Transaction, []SkippedTransaction, error) {
	rows, err := db.Query(`SELECT id,source,account,external_id,type,asset,quantity,quote_currency,price,amount,amount_currency,fee,fee_currency,timestamp,created_at,updated_at,raw_payload,metadata FROM transactions WHERE exported_at IS NULL OR exported_at = 0`)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var txns []models.Transaction
	var skipped []SkippedTransaction
	for rows.Next() {
		var t models.Transaction
		var qty, price, amount, fee, metadata string
		if err := rows.Scan(&t.ID, &t.Source, &t.Account, &t.ExternalID, &t.Type, &t.Asset, &qty, &t.QuoteCurrency, &price, &amount, &t.AmountCurrency, &fee, &t.FeeCurrency, &t.Timestamp, &t.CreatedAt, &t.UpdatedAt, &t.RawPayload, &metadata); err != nil {
			return nil, nil, err
		}
		var rowSkips []SkippedTransaction
		for _, f := range []struct {
			dst   *decimal.Decimal
			field string
			value string
		}{
			{&t.Quantity, "quantity", qty},
			{&t.Price, "price", price},
			{&t.Amount, "amount", amount},
			{&t.Fee, "fee", fee},
		} {
			if f.value == "" {
				continue
			}
			d, err := decimal.NewFromString(f.value)
			if err != nil {
				rowSkips = append(rowSkips, SkippedTransaction{ID: t.ID, Field: f.field, Value: f.value, Err: err})
				continue
			}
			*f.dst = d
		}
		if len(rowSkips) > 0 {
			skipped = append(skipped, rowSkips...)
			continue
		}
		if metadata != "" {
			var meta map[string]string
			if err := json.Unmarshal([]byte(metadata), &meta); err == nil {
				t.Metadata = meta
			}
		}
		txns = append(txns, t)
	}
	return txns, skipped, rows.Err()
}

// MarkTransactionsExported sets exported_at to ts for given ids.
func MarkTransactionsExported(db *DB, ids []int64, ts int64) error {
	if len(ids) == 0 {
		return nil
	}
	placeholders := []string{}
	args := []interface{}{ts}
	for _, id := range ids {
		placeholders = append(placeholders, "?")
		args = append(args, id)
	}
	query := fmt.Sprintf("UPDATE transactions SET exported_at = ? WHERE id IN (%s)", strings.Join(placeholders, ","))
	_, err := db.Exec(query, args...)
	return err
}
