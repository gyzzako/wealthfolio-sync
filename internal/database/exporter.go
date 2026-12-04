package database

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/shopspring/decimal"

	"github.com/example/wealthfolio-sync/internal/models"
)

// GetUnexportedTransactions fetches transactions where exported_at is null or 0.
func GetUnexportedTransactions(db *DB) ([]models.Transaction, error) {
	rows, err := db.Query(`SELECT id,source,account,external_id,type,asset,quantity,quote_currency,price,amount,amount_currency,fee,fee_currency,timestamp,created_at,updated_at,raw_payload,metadata FROM transactions WHERE exported_at IS NULL OR exported_at = 0`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var txns []models.Transaction
	for rows.Next() {
		var t models.Transaction
		var qty, price, amount, fee, metadata string
		if err := rows.Scan(&t.ID, &t.Source, &t.Account, &t.ExternalID, &t.Type, &t.Asset, &qty, &t.QuoteCurrency, &price, &amount, &t.AmountCurrency, &fee, &t.FeeCurrency, &t.Timestamp, &t.CreatedAt, &t.UpdatedAt, &t.RawPayload, &metadata); err != nil {
			return nil, err
		}
		if qty != "" {
			if d, err := decimal.NewFromString(qty); err == nil {
				t.Quantity = d
			}
		}
		if price != "" {
			if d, err := decimal.NewFromString(price); err == nil {
				t.Price = d
			}
		}
		if amount != "" {
			if d, err := decimal.NewFromString(amount); err == nil {
				t.Amount = d
			}
		}
		if fee != "" {
			if d, err := decimal.NewFromString(fee); err == nil {
				t.Fee = d
			}
		}
		if metadata != "" {
			var meta map[string]string
			if err := json.Unmarshal([]byte(metadata), &meta); err == nil {
				t.Metadata = meta
			}
		}
		txns = append(txns, t)
	}
	return txns, rows.Err()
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
