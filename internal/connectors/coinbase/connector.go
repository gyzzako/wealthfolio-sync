// Package coinbase implements the Coinbase Exchange read-only connector
// against the official Exchange REST API (https://api.exchange.coinbase.com).
//
// It covers:
//   - buys/sells (trades)     -> GET /accounts/{id}/ledger (match entries)
//   - fees                     -> GET /accounts/{id}/ledger (fee entries)
//   - transfers / conversions  -> GET /accounts/{id}/ledger (transfer/conversion/rebate)
//   - deposits / withdrawals   -> GET /accounts/{id}/transfers
//
// The /fills endpoint is intentionally not used: it requires an order_id or
// product_id filter, and the set of products the profile trades in is not
// enumerable through a read-only call â€” ledger match entries already capture
// fills (side, price, size) with no filter required.
//
// Credentials come from the environment (COINBASE_API_KEY, COINBASE_API_SECRET,
// COINBASE_API_PASSPHRASE) and are never logged.
package coinbase

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/shopspring/decimal"

	"github.com/gyzzako/wealthfolio-sync/internal/connectors"
	"github.com/gyzzako/wealthfolio-sync/internal/connectors/httpx"
	"github.com/gyzzako/wealthfolio-sync/internal/database"
	"github.com/gyzzako/wealthfolio-sync/internal/models"
)

const (
	// DefaultBaseURL is the official Coinbase Exchange production REST base URL.
	DefaultBaseURL = "https://api.exchange.coinbase.com"

	// DefaultLookback is the initial-sync window when no state exists yet.
	DefaultLookback = 30 * 24 * time.Hour
	// OverlapWindow re-fetches a short window before the last processed
	// timestamp so records near the boundary are not missed. Overlapping
	// records are deduplicated through the database.
	OverlapWindow = 5 * time.Minute

	maxPages = 50

	// paginationCapMsg is logged when a leg exhausts maxPages: the leg stops
	// mid-history while the sync state still advances past the unfetched
	// records, so truncation must be visible.
	paginationCapMsg = "pagination cap reached — results may be incomplete"
)

type CoinbaseConnector struct {
	db              *database.DB
	baseURL         string
	initialLookback time.Duration
	dryRun          bool
	client          *httpx.Client
	now             func() time.Time
}

// New returns a Coinbase connector wired to the live Exchange API.
// initialLookback <= 0 selects the default lookback (DefaultLookback).
// dryRun reports what would be inserted without writing anything.
func New(db *database.DB, initialLookback time.Duration, dryRun bool) *CoinbaseConnector {
	baseURL := os.Getenv("COINBASE_BASE_URL")
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	return newWithBaseURL(db, baseURL, initialLookback, dryRun)
}

func newWithBaseURL(db *database.DB, baseURL string, initialLookback time.Duration, dryRun bool) *CoinbaseConnector {
	baseURL = strings.TrimRight(baseURL, "/")
	if initialLookback <= 0 {
		initialLookback = DefaultLookback
	}
	// 10 req/s conservative default for the account endpoints; /accounts is
	// 25 req/s in reality but this keeps the whole sync well under limits.
	return &CoinbaseConnector{
		db:              db,
		baseURL:         baseURL,
		initialLookback: initialLookback,
		dryRun:          dryRun,
		client:          httpx.New(nil, 100*time.Millisecond, 4),
		now:             time.Now,
	}
}

func (c *CoinbaseConnector) Name() string { return "coinbase" }

type credentials struct {
	key, secret, passphrase string
}

func (c *CoinbaseConnector) credentials() (*credentials, error) {
	key := os.Getenv("COINBASE_API_KEY")
	secret := os.Getenv("COINBASE_API_SECRET")
	passphrase := os.Getenv("COINBASE_API_PASSPHRASE")
	if key == "" || secret == "" || passphrase == "" {
		return nil, fmt.Errorf("Coinbase credentials missing (COINBASE_API_KEY, COINBASE_API_SECRET, COINBASE_API_PASSPHRASE)")
	}
	return &credentials{key, secret, passphrase}, nil
}

// signature builds Base64(HMAC-SHA256(base64-decoded secret, timestamp+GET+path)).
// requestPath is the path only â€” never the query string.
func signature(secret, timestamp, requestPath string) (string, error) {
	raw, err := base64.StdEncoding.DecodeString(secret)
	if err != nil {
		return "", fmt.Errorf("decode secret: %w", err)
	}
	prehash := timestamp + http.MethodGet + requestPath
	h := hmac.New(sha256.New, raw)
	h.Write([]byte(prehash))
	return base64.StdEncoding.EncodeToString(h.Sum(nil)), nil
}

func (c *CoinbaseConnector) newRequest(ctx context.Context, creds *credentials, path string) (*http.Request, error) {
	timestamp := strconv.FormatInt(c.now().UTC().Unix(), 10)
	sign, err := signature(creds.secret, timestamp, path)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("CB-ACCESS-KEY", creds.key)
	req.Header.Set("CB-ACCESS-SIGN", sign)
	req.Header.Set("CB-ACCESS-TIMESTAMP", timestamp)
	req.Header.Set("CB-ACCESS-PASSPHRASE", creds.passphrase)
	req.Header.Set("Accept", "application/json")
	return req, nil
}

func (c *CoinbaseConnector) getJSON(ctx context.Context, creds *credentials, path string, query url.Values, out interface{}) error {
	// The signature uses the path only (never the query string), so the
	// query is appended to the final URL after signing.
	resp, err := c.client.Do(ctx, func() (*http.Request, error) {
		r, err := c.newRequest(ctx, creds, path)
		if err != nil {
			return nil, err
		}
		r.URL.RawQuery = query.Encode()
		return r, nil
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 32*1024*1024))
	if err != nil {
		return fmt.Errorf("read response body: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("Coinbase API error: HTTP %s", resp.Status)
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	return nil
}

// syncWindow computes the earliest timestamp worth fetching.
func (c *CoinbaseConnector) syncWindow(state connectors.SyncState) time.Time {
	now := c.now()
	if state.LastTimestamp > 0 {
		return time.UnixMilli(state.LastTimestamp - OverlapWindow.Milliseconds()).UTC()
	}
	return now.Add(-c.initialLookback).UTC()
}

type insertStats struct {
	newCount int
	dupCount int
	errCount int
	byType   map[string]int
}

func (c *CoinbaseConnector) insert(txn models.Transaction, stats *insertStats) {
	if txn.ExternalID == "" {
		stats.errCount++
		slog.Warn("skipping transaction without external id", "source", txn.Source)
		return
	}
	if c.dryRun {
		exists, err := database.TransactionExists(c.db, txn.Source, txn.Account, txn.ExternalID)
		if err != nil {
			stats.errCount++
			slog.Error("failed to check transaction existence", "source", txn.Source, "external_id", txn.ExternalID, "err", err)
			return
		}
		if exists {
			stats.dupCount++
		} else {
			stats.newCount++
			if txn.Type != "" {
				if stats.byType == nil {
					stats.byType = map[string]int{}
				}
				stats.byType[string(txn.Type)]++
			}
		}
		return
	}
	inserted, err := database.InsertTransaction(c.db, txn)
	if err != nil {
		stats.errCount++
		slog.Error("failed to insert transaction", "source", txn.Source, "external_id", txn.ExternalID, "err", err)
		return
	}
	if inserted {
		stats.newCount++
		if txn.Type != "" {
			if stats.byType == nil {
				stats.byType = map[string]int{}
			}
			stats.byType[string(txn.Type)]++
		}
		return
	}
	stats.dupCount++
}

// account represents one Coinbase Exchange account.
type account struct {
	ID             string `json:"id"`
	Currency       string `json:"currency"`
	Balance        string `json:"balance"`
	Available      string `json:"available"`
	ProfileID      string `json:"profile_id"`
	TradingEnabled bool   `json:"trading_enabled"`
	DisplayName    string `json:"display_name"`
}

func (c *CoinbaseConnector) Sync(ctx context.Context, state connectors.SyncState) (connectors.SyncResult, error) {
	creds, err := c.credentials()
	if err != nil {
		return connectors.SyncResult{}, err
	}

	result := connectors.SyncResult{}
	maxTimestamp := state.LastTimestamp
	begin := c.syncWindow(state)
	end := c.now().UTC()
	var legErrs []error

	// One auth failure on /accounts is fatal — nothing else can proceed.
	var accounts []account
	if err := c.getJSON(ctx, creds, "/accounts", nil, &accounts); err != nil {
		return result, err
	}

	// syncLeg folds one leg's counts and timestamp into result and
	// maxTimestamp, and records leg-level failures. A leg failure is
	// returned from Sync so the scheduler marks the run FAILED; the state
	// is not advanced, so the next sync re-fetches the window.
	syncLeg := func(name, account string, stats insertStats, maxTS int64, legErr error) {
		result.NewCount += stats.newCount
		result.Duplicates += stats.dupCount
		result.Errors += stats.errCount
		for typ, n := range stats.byType {
			if result.ByType == nil {
				result.ByType = map[string]int{}
			}
			result.ByType[typ] += n
		}
		if maxTS > maxTimestamp {
			maxTimestamp = maxTS
		}
		if legErr != nil {
			slog.Error("Coinbase "+name+" sync failed", "account", account, "err", legErr)
			result.Errors++
			legErrs = append(legErrs, fmt.Errorf("%s(%s): %w", name, account, legErr))
		}
	}

	for _, acc := range accounts {
		if ctx.Err() != nil {
			break
		}

		ledgerStats, maxTS, err := c.syncLedger(ctx, creds, acc, begin, end)
		syncLeg("ledger", acc.ID, ledgerStats, maxTS, err)

		trStats, maxTS, err := c.syncTransfers(ctx, creds, acc, begin, end)
		syncLeg("transfers", acc.ID, trStats, maxTS, err)
	}

	if len(legErrs) > 0 {
		return result, fmt.Errorf("coinbase sync failed: %w", errors.Join(legErrs...))
	}

	if !c.dryRun {
		newState := connectors.SyncState{
			Source:        "coinbase",
			LastSync:      c.now().UnixMilli(),
			LastTimestamp: maxTimestamp,
		}
		if err := database.UpsertSyncState(c.db, newState); err != nil {
			slog.Error("failed to upsert Coinbase sync state", "err", err)
		}
	}

	return result, nil
}

// ledgerEntry mirrors one ledger entry.
type ledgerEntry struct {
	ID        string            `json:"id"`
	Amount    string            `json:"amount"`
	Balance   string            `json:"balance"`
	CreatedAt string            `json:"created_at"`
	Type      string            `json:"type"`
	Details   map[string]string `json:"details"`
}

func (c *CoinbaseConnector) syncLedger(ctx context.Context, creds *credentials, acc account, begin, end time.Time) (insertStats, int64, error) {
	var stats insertStats
	var maxTS int64

	query := url.Values{}
	query.Set("start_date", formatRFC3339(begin))
	query.Set("end_date", formatRFC3339(end))
	query.Set("limit", "100")

	current := query
	for page := 0; page < maxPages; page++ {
		path := fmt.Sprintf("/accounts/%s/ledger", acc.ID)
		var records []ledgerEntry
		if err := c.getJSON(ctx, creds, path, current, &records); err != nil {
			return stats, maxTS, err
		}
		if len(records) == 0 {
			return stats, maxTS, nil
		}

		for _, rec := range records {
			ts := parseTime(rec.CreatedAt)
			if ts > maxTS {
				maxTS = ts
			}
			txn, ok := normalizeLedgerEntry(rec, acc)
			if !ok {
				stats.errCount++
				continue
			}
			c.insert(txn, &stats)
		}

		// Latest-first: the last record is the oldest. Stop on short page or
		// when the oldest entry is outside the window.
		if len(records) < 100 {
			return stats, maxTS, nil
		}
		oldest := records[len(records)-1]
		oldestTS := parseTime(oldest.CreatedAt)
		if oldestTS > 0 && oldestTS <= begin.UnixMilli() {
			return stats, maxTS, nil
		}

		// Newer entries first; paginate older via the `after` cursor.
		current = url.Values{}
		current.Set("start_date", formatRFC3339(begin))
		current.Set("end_date", formatRFC3339(end))
		current.Set("limit", "100")
		current.Set("after", oldest.ID)
	}

	slog.Warn(paginationCapMsg, "source", "coinbase", "leg", "ledger", "max_pages", maxPages)
	return stats, maxTS, nil
}

// logInvalidDecimal records a decimal field of a source record that could
// not be parsed. The raw record is preserved in RawPayload; callers apply
// their fallback (zero or the entry amount) so a corrupt detail never drops
// a real movement.
func logInvalidDecimal(raw, field, externalID, leg string, err error) {
	slog.Error("invalid decimal field in source record",
		"source", "coinbase", "leg", leg, "field", field, "external_id", externalID,
		"value", raw, "error", err)
}

// normalizeLedgerEntry maps a ledger entry to a normalized transaction.
// Asset/amount come from the account currency unless the entry is a match,
// where the asset and quote derive from the product_id in details.
func normalizeLedgerEntry(rec ledgerEntry, acc account) (models.Transaction, bool) {
	if rec.ID == "" {
		return models.Transaction{}, false
	}
	ts := parseTime(rec.CreatedAt)
	if ts <= 0 {
		slog.Error("record without usable timestamp; rejected",
			"source", "coinbase", "leg", "ledger", "field", "created_at",
			"external_id", rec.ID, "value", rec.CreatedAt)
		return models.Transaction{}, false
	}

	amt, err := decimal.NewFromString(strings.TrimSpace(rec.Amount))
	if err != nil {
		return models.Transaction{}, false
	}

	txn := models.Transaction{
		Source:     "coinbase",
		Account:    acc.ID,
		ExternalID: rec.ID,
		Timestamp:  ts,
		CreatedAt:  time.Now().UnixMilli(),
		UpdatedAt:  time.Now().UnixMilli(),
		Metadata: map[string]string{
			"type": rec.Type,
		},
	}
	if rec.Balance != "" {
		txn.Metadata["balance"] = rec.Balance
	}
	// Carry the trade details through (side, price, size, product_id, ...).
	for k, v := range rec.Details {
		txn.Metadata[k] = v
	}

	// For a match entry the asset/quote derive from the product_id; the
	// amount in the details is the size in base currency.
	if rec.Type == "match" {
		productID := rec.Details["product_id"]
		base, quote := splitProductID(productID)
		txn.Type = models.TxTypeOther
		if side := rec.Details["side"]; side != "" {
			if strings.EqualFold(side, "buy") {
				txn.Type = models.TxTypeBuy
			} else if strings.EqualFold(side, "sell") {
				txn.Type = models.TxTypeSell
			}
		}
		txn.Asset = base
		txn.QuoteCurrency = quote
		if sizeStr := rec.Details["size"]; sizeStr != "" {
			if size, err := decimal.NewFromString(strings.TrimSpace(sizeStr)); err != nil {
				logInvalidDecimal(sizeStr, "size", rec.ID, "ledger", err)
				txn.Quantity = abs(amt)
			} else {
				txn.Quantity = size
			}
		} else {
			txn.Quantity = abs(amt)
		}
		if priceStr := rec.Details["price"]; priceStr != "" {
			if price, err := decimal.NewFromString(strings.TrimSpace(priceStr)); err != nil {
				logInvalidDecimal(priceStr, "price", rec.ID, "ledger", err)
			} else {
				txn.Price = price
			}
		}
		if txn.Asset == "" {
			txn.Asset = acc.Currency
		}
		amt = txn.Quantity.Mul(txn.Price)
		if txn.QuoteCurrency == "" {
			txn.QuoteCurrency = acc.Currency
		}
		if txn.Type == models.TxTypeOther {
			// No side info â€” keep the entry as a plain trade.
			txn.Type = models.TxTypeOther
		}
		txn.Amount = amt
		txn.AmountCurrency = txn.QuoteCurrency
		txn.Fee = decimal.Zero
		txn.FeeCurrency = ""
		txn.Metadata["product_id"] = productID
		if tradeID := rec.Details["trade_id"]; tradeID != "" {
			txn.Metadata["trade_id"] = tradeID
		}
		txn.Timestamp = ts
		if raw, err := json.Marshal(rec); err == nil {
			txn.RawPayload = raw
		}
		return txn, true
	}

	// Non-match entries: asset is the account currency, amount is the signed
	// balance movement. Fee entries are already-negative amounts.
	switch rec.Type {
	case "transfer", "conversion", "match_conversion":
		txn.Type = models.TxTypeTransfer
	case "match": // handled above
		txn.Type = models.TxTypeOther
	case "fee", "otc_fee", "rfq_fee", "conversion_fee":
		txn.Type = models.TxTypeFee
	case "rebate", "tax_credit", "stake_wrap":
		txn.Type = models.TxTypeReward
	case "margin_interest":
		txn.Type = models.TxTypeInterest
	case "redeem":
		txn.Type = models.TxTypeOther
	default:
		txn.Type = models.TxTypeOther
	}

	txn.Asset = acc.Currency
	txn.QuoteCurrency = acc.Currency
	txn.Quantity = abs(amt)
	txn.Price = decimal.NewFromInt(1)
	txn.Amount = abs(amt)
	txn.AmountCurrency = acc.Currency
	txn.Fee = decimal.Zero
	txn.FeeCurrency = ""
	if txn.Type == models.TxTypeFee {
		// The entry amount IS the fee â€” preserve it as a positive fee.
		txn.Fee = abs(amt)
		txn.FeeCurrency = acc.Currency
		txn.Amount = abs(amt)
		txn.AmountCurrency = acc.Currency
	}

	if raw, err := json.Marshal(rec); err == nil {
		txn.RawPayload = raw
	}
	return txn, true
}

// splitProductID splits "BTC-USD" into base and quote. Defensive: a
// malformed product id yields the raw value as base with no quote.
func splitProductID(productID string) (base, quote string) {
	parts := strings.Split(productID, "-")
	if len(parts) != 2 {
		return productID, ""
	}
	return parts[0], parts[1]
}

func abs(d decimal.Decimal) decimal.Decimal {
	if d.IsNegative() {
		return d.Neg()
	}
	return d
}

// transferEntry mirrors one transfer (deposit/withdrawal).
type transferEntry struct {
	ID          string            `json:"id"`
	Type        string            `json:"type"`
	Currency    string            `json:"currency"`
	Amount      string            `json:"amount"`
	CreatedAt   string            `json:"created_at"`
	CompletedAt string            `json:"completed_at"`
	Details     map[string]string `json:"details"`
}

func (c *CoinbaseConnector) syncTransfers(ctx context.Context, creds *credentials, acc account, begin, end time.Time) (insertStats, int64, error) {
	var stats insertStats
	var maxTS int64

	query := url.Values{}
	query.Set("limit", "100")
	current := query
	// prevOldestID tracks the previous page's oldest entry to detect a cursor
	// that cannot advance.
	var prevOldestID string

	for page := 0; page < maxPages; page++ {
		path := fmt.Sprintf("/accounts/%s/transfers", acc.ID)
		var records []transferEntry
		if err := c.getJSON(ctx, creds, path, current, &records); err != nil {
			return stats, maxTS, err
		}
		if len(records) == 0 {
			return stats, maxTS, nil
		}

		for _, rec := range records {
			ts := parseTime(rec.CreatedAt)
			if ts > maxTS {
				maxTS = ts
			}
			txn, ok := normalizeTransfer(rec, acc)
			if !ok {
				stats.errCount++
				continue
			}
			c.insert(txn, &stats)
		}

		if len(records) < 100 {
			return stats, maxTS, nil
		}
		oldest := records[len(records)-1]
		oldestTS := parseTime(oldest.CreatedAt)
		if oldestTS > 0 && oldestTS <= begin.UnixMilli() {
			return stats, maxTS, nil
		}

		// The `after` cursor is built from the oldest entry's creation date.
		// If this page's oldest entry repeats the previous page's, the cursor
		// cannot advance — more transfers share the cursor value than fit in
		// one page. Fail loudly instead of spinning to maxPages and silently
		// losing the older records.
		if oldest.ID == prevOldestID {
			return stats, maxTS, fmt.Errorf("transfers pagination stuck at %s: the oldest entry repeated across pages (%d transfers share the cursor value); narrow the sync window manually", oldest.CreatedAt, len(records))
		}
		prevOldestID = oldest.ID

		// The transfers endpoint paginates on before/after dates; use the
		// oldest entry's creation date as the `after` cursor.
		current = url.Values{}
		current.Set("limit", "100")
		current.Set("after", formatDate(oldest.CreatedAt))
	}

	slog.Warn(paginationCapMsg, "source", "coinbase", "leg", "transfers", "max_pages", maxPages)
	return stats, maxTS, nil
}

func normalizeTransfer(rec transferEntry, acc account) (models.Transaction, bool) {
	if rec.ID == "" {
		return models.Transaction{}, false
	}
	ts := parseTime(rec.CreatedAt)
	if ts <= 0 {
		slog.Error("record without usable timestamp; rejected",
			"source", "coinbase", "leg", "transfers", "field", "created_at",
			"external_id", rec.ID, "value", rec.CreatedAt)
		return models.Transaction{}, false
	}

	amt, err := decimal.NewFromString(strings.TrimSpace(rec.Amount))
	if err != nil {
		return models.Transaction{}, false
	}

	txType := models.TxTypeOther
	switch rec.Type {
	case "deposit", "internal_deposit":
		txType = models.TxTypeDeposit
	case "withdraw", "internal_withdraw":
		txType = models.TxTypeWithdrawal
	}

	txn := models.Transaction{
		Source:         "coinbase",
		Account:        acc.ID,
		ExternalID:     rec.ID,
		Type:           txType,
		Asset:          rec.Currency,
		Quantity:       abs(amt),
		QuoteCurrency:  rec.Currency,
		Price:          decimal.NewFromInt(1),
		Amount:         abs(amt),
		AmountCurrency: rec.Currency,
		Timestamp:      ts,
		CreatedAt:      time.Now().UnixMilli(),
		UpdatedAt:      time.Now().UnixMilli(),
		Metadata: map[string]string{
			"type":         rec.Type,
			"completed_at": rec.CompletedAt,
		},
	}
	for k, v := range rec.Details {
		txn.Metadata[k] = v
	}
	if raw, err := json.Marshal(rec); err == nil {
		txn.RawPayload = raw
	}
	return txn, true
}

// formatRFC3339 renders a time for the ledger's start_date/end_date filters
// (RFC3339 or "2006-01-02T15:04:05" â€” the API accepts both).
func formatRFC3339(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}

// formatDate renders an RFC3339-ish time for the transfers `after`/`before`
// cursor.
func formatDate(s string) string {
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.UTC().Format(time.RFC3339)
	}
	return s
}

// parseTime converts any of the accepted ledger/transfer timestamps
// (RFC3339, plain "2006-01-02T15:04:05", or date) to Unix milliseconds.
// Returns 0 when the value cannot be parsed.
func parseTime(s string) int64 {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.UnixMilli()
	}
	if t, err := time.Parse("2006-01-02T15:04:05", s); err == nil {
		return t.UTC().UnixMilli()
	}
	if t, err := time.Parse("2006-01-02", s); err == nil {
		return t.UTC().UnixMilli()
	}
	return 0
}
