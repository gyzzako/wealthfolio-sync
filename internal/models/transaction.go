package models

import (
	"github.com/shopspring/decimal"
)

// TransactionType represents the type of financial transaction.
type TransactionType string

const (
	TxTypeBuy        TransactionType = "BUY"
	TxTypeSell       TransactionType = "SELL"
	TxTypeDeposit    TransactionType = "DEPOSIT"
	TxTypeWithdrawal TransactionType = "WITHDRAWAL"
	TxTypeTransfer   TransactionType = "TRANSFER"
	TxTypeFee        TransactionType = "FEE"
	TxTypeInterest   TransactionType = "INTEREST"
	TxTypeDividend   TransactionType = "DIVIDEND"
	TxTypeReward     TransactionType = "REWARD"
	TxTypeTax        TransactionType = "TAX"
	TxTypeOther      TransactionType = "OTHER"
)

// Transaction represents a normalized transaction from any source.
// All monetary values use decimal for precision.
// Timestamps are UTC epoch milliseconds.
// RawPayload stores the original source data for debugging.
// Metadata holds arbitrary key/value pairs from the source.
type Transaction struct {
	ID             int64
	Source         string // e.g. "okx", "coinbase", "traderepublic"
	Account        string // account identifier on the source
	ExternalID     string // identifier provided by the source
	Type           TransactionType
	Asset          string          // e.g. "BTC"
	Quantity       decimal.Decimal // amount of asset
	QuoteCurrency  string          // e.g. "USD"
	Price          decimal.Decimal // unit price of asset in quote currency
	Amount         decimal.Decimal // total amount = quantity * price
	AmountCurrency string          // currency of Amount
	Metadata       map[string]string
	Fee            decimal.Decimal
	FeeCurrency    string
	Timestamp      int64 // Unix epoch ms UTC (source timestamp)
	RawPayload     []byte
	CreatedAt      int64 // record creation (local, epoch ms)
	UpdatedAt      int64 // record last update (local, epoch ms)
}
