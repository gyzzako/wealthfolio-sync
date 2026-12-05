// Package okx implements the OKX read-only connector against the official
// OKX REST API (https://www.okx.com).
//
// It covers:
//   - spot buys/sells          -> GET /api/v5/trade/fills-history
//   - deposits                 -> GET /api/v5/asset/deposit-history
//   - withdrawals              -> GET /api/v5/asset/withdrawal-history
//   - transfers/other movements -> GET /api/v5/account/bills (7-day window)
//
// Credentials come from the environment (OKX_API_KEY, OKX_API_SECRET,
// OKX_API_PASSPHRASE) and are never logged.
package okx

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
	// DefaultBaseURL is the official OKX production REST base URL.
	// Regional override via OKX_BASE_URL (e.g. us.okx.com, eea.okx.com).
	DefaultBaseURL = "https://www.okx.com"

	// DefaultLookback is the initial-sync window when no state exists yet.
	DefaultLookback = 30 * 24 * time.Hour
	// OverlapWindow re-fetches a short window before the last processed
	// timestamp so records near the boundary are not missed. Overlapping
	// records are deduplicated through the database.
	OverlapWindow = 5 * time.Minute

	maxPages = 50

	// Endpoint query windows: fills-history only covers the last 3 months and
	// bills only the last 7 days. A stale LastTimestamp (long downtime) would
	// otherwise send a begin older than the window, the endpoint rejects it,
	// the leg fails before the sync state advances, and the same stale begin
	// repeats forever. windowMargin buffers clock skew at the window edge.
	// Records older than a leg's window are unreachable through that endpoint
	// by design; the archive importer covers older history.
	fillsMaxWindow = 90 * 24 * time.Hour
	billsMaxWindow = 7 * 24 * time.Hour
	windowMargin   = time.Hour

	// paginationCapMsg is logged when a leg exhausts maxPages: the leg stops
	// mid-history while the sync state still advances past the unfetched
	// records, so truncation must be visible.
	paginationCapMsg = "pagination cap reached — results may be incomplete"
)

type OkxConnector struct {
	db              *database.DB
	baseURL         string
	initialLookback time.Duration
	dryRun          bool
	fills           *httpx.Client
	deposits        *httpx.Client
	withdraw        *httpx.Client
	bills           *httpx.Client
	archive         *httpx.Client
	now             func() time.Time
}

// New returns an OKX connector wired to the live API.
// initialLookback <= 0 selects the default lookback (DefaultLookback).
// dryRun reports what would be inserted without writing anything.
func New(db *database.DB, initialLookback time.Duration, dryRun bool) *OkxConnector {
	baseURL := os.Getenv("OKX_BASE_URL")
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	return newWithBaseURL(db, baseURL, initialLookback, dryRun)
}

func newWithBaseURL(db *database.DB, baseURL string, initialLookback time.Duration, dryRun bool) *OkxConnector {
	baseURL = strings.TrimRight(baseURL, "/")
	if initialLookback <= 0 {
		initialLookback = DefaultLookback
	}
	return &OkxConnector{
		db:              db,
		baseURL:         baseURL,
		initialLookback: initialLookback,
		dryRun:          dryRun,
		fills:           httpx.New(nil, time.Second/5, 4),        // 10 req/2s -> 5 req/s
		deposits:        httpx.New(nil, 170*time.Millisecond, 4), // 6 req/s
		withdraw:        httpx.New(nil, 170*time.Millisecond, 4), // 6 req/s
		bills:           httpx.New(nil, 200*time.Millisecond, 4), // 5 req/s
		archive:         httpx.New(nil, 200*time.Millisecond, 4), // 10 req/2s
		now:             time.Now,
	}
}

func (c *OkxConnector) Name() string { return "okx" }

type credentials struct {
	key, secret, passphrase string
}

func (c *OkxConnector) credentials() (*credentials, error) {
	key := os.Getenv("OKX_API_KEY")
	secret := os.Getenv("OKX_API_SECRET")
	passphrase := os.Getenv("OKX_API_PASSPHRASE")
	if key == "" || secret == "" || passphrase == "" {
		return nil, fmt.Errorf("OKX credentials missing (OKX_API_KEY, OKX_API_SECRET, OKX_API_PASSPHRASE)")
	}
	return &credentials{key, secret, passphrase}, nil
}

func hmacSHA256(secret, message string) []byte {
	h := hmac.New(sha256.New, []byte(secret))
	h.Write([]byte(message))
	return h.Sum(nil)
}

// requestPath is the path used for the signature: path + query string.
func requestPath(path string, query url.Values) string {
	if len(query) == 0 {
		return path
	}
	return path + "?" + query.Encode()
}

// newRequest builds a signed GET request. Credentials are never logged.
func (c *OkxConnector) newRequest(ctx context.Context, creds *credentials, path string, query url.Values) (*http.Request, error) {
	timestamp := c.now().UTC().Format("2006-01-02T15:04:05.000Z07:00")
	fullPath := requestPath(path, query)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+fullPath, nil)
	if err != nil {
		return nil, err
	}
	signature := base64.StdEncoding.EncodeToString(hmacSHA256(creds.secret, timestamp+http.MethodGet+fullPath+""))
	req.Header.Set("OK-ACCESS-KEY", creds.key)
	req.Header.Set("OK-ACCESS-SIGN", signature)
	req.Header.Set("OK-ACCESS-TIMESTAMP", timestamp)
	req.Header.Set("OK-ACCESS-PASSPHRASE", creds.passphrase)
	req.Header.Set("Accept", "application/json")
	return req, nil
}

// getJSON performs one authenticated GET request and unmarshals `out` from
// the `data` field of the OKX response envelope. 4xx/5xx responses are
// returned as plain errors (the HTTP client retries transient failures).
func (c *OkxConnector) getJSON(ctx context.Context, client *httpx.Client, creds *credentials, path string, query url.Values, out interface{}) error {
	resp, err := client.Do(ctx, func() (*http.Request, error) {
		return c.newRequest(ctx, creds, path, query)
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
		return fmt.Errorf("OKX API error: HTTP %s", resp.Status)
	}
	return decodeEnvelope(body, out)
}

// decodeEnvelope unmarshals the OKX response envelope and its `data` field.
func decodeEnvelope(body []byte, out interface{}) error {
	var envelope struct {
		Code string          `json:"code"`
		Msg  string          `json:"msg"`
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return fmt.Errorf("decode response envelope: %w", err)
	}
	if envelope.Code != "0" {
		return fmt.Errorf("OKX API error code %s: %s", envelope.Code, envelope.Msg)
	}
	if envelope.Data == nil || len(envelope.Data) == 0 {
		return fmt.Errorf("OKX API response missing data field")
	}
	if err := json.Unmarshal(envelope.Data, out); err != nil {
		return fmt.Errorf("decode response data: %w", err)
	}
	return nil
}

// syncWindow computes the earliest timestamp worth fetching.
func (c *OkxConnector) syncWindow(state connectors.SyncState) int64 {
	now := c.now().UnixMilli()
	if state.LastTimestamp > 0 {
		return state.LastTimestamp - OverlapWindow.Milliseconds()
	}
	return now - c.initialLookback.Milliseconds()
}

// clampWindow raises begin so it never precedes the endpoint's query window
// (now - maxWindow + windowMargin). begin <= 0 (first sync) is returned
// unchanged: the configured lookback already bounds it. Clamping only ever
// raises begin, never lowers it.
func (c *OkxConnector) clampWindow(begin int64, maxWindow time.Duration) int64 {
	if begin <= 0 {
		return begin
	}
	floor := c.now().Add(-maxWindow + windowMargin).UnixMilli()
	if begin < floor {
		return floor
	}
	return begin
}

type insertStats struct {
	newCount int
	dupCount int
	errCount int
	byType   map[string]int
}

func (c *OkxConnector) insert(txn models.Transaction, stats *insertStats) {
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

func (c *OkxConnector) Sync(ctx context.Context, state connectors.SyncState) (connectors.SyncResult, error) {
	creds, err := c.credentials()
	if err != nil {
		return connectors.SyncResult{}, err
	}

	result := connectors.SyncResult{}
	maxTimestamp := state.LastTimestamp
	begin := c.syncWindow(state)
	var legErrs []error

	// syncLeg folds one leg's counts and timestamp into result and
	// maxTimestamp, and records leg-level failures. A leg failure is
	// returned from Sync so the scheduler marks the run FAILED; the state
	// is not advanced, so the next sync re-fetches the window.
	syncLeg := func(name string, stats insertStats, maxTS int64, legErr error) {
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
			slog.Error("OKX "+name+" sync failed", "err", legErr)
			result.Errors++
			legErrs = append(legErrs, fmt.Errorf("%s: %w", name, legErr))
		}
	}

	fills, maxTS, err := c.syncFills(ctx, creds, c.clampWindow(begin, fillsMaxWindow))
	syncLeg("fills", fills, maxTS, err)

	deposits, maxTS, err := c.syncDeposits(ctx, creds, begin)
	syncLeg("deposits", deposits, maxTS, err)

	withdrawals, maxTS, err := c.syncWithdrawals(ctx, creds, begin)
	syncLeg("withdrawals", withdrawals, maxTS, err)

	bills, maxTS, err := c.syncBills(ctx, creds, c.clampWindow(begin, billsMaxWindow))
	syncLeg("bills", bills, maxTS, err)

	if len(legErrs) > 0 {
		return result, fmt.Errorf("okx sync failed: %w", errors.Join(legErrs...))
	}

	if !c.dryRun {
		newState := connectors.SyncState{
			Source:        "okx",
			LastSync:      c.now().UnixMilli(),
			LastTimestamp: maxTimestamp,
		}
		if err := database.UpsertSyncState(c.db, newState); err != nil {
			slog.Error("failed to upsert OKX sync state", "err", err)
		}
	}

	return result, nil
}

// ---------------------------------------------------------------------------
// fills
// ---------------------------------------------------------------------------

type fillRecord struct {
	Side     string `json:"side"`
	FillSz   string `json:"fillSz"`
	FillPx   string `json:"fillPx"`
	FillTime string `json:"fillTime"`
	Ts       string `json:"ts"`
	Fee      string `json:"fee"`
	FeeCcy   string `json:"feeCcy"`
	BillId   string `json:"billId"`
	TradeId  string `json:"tradeId"`
	OrdId    string `json:"ordId"`
	ClOrdId  string `json:"clOrdId"`
	InstId   string `json:"instId"`
	InstType string `json:"instType"`
	SubType  string `json:"subType"`
	ExecType string `json:"execType"`
}

// fillsHistory â€” last 3 months, requires instType (SPOT here).
func (c *OkxConnector) syncFills(ctx context.Context, creds *credentials, begin int64) (insertStats, int64, error) {
	var stats insertStats
	var maxTS int64

	// Spot-only trades; the spec covers spot buys/sells.
	query := url.Values{}
	query.Set("instType", "SPOT")
	query.Set("limit", "100")
	if begin > 0 {
		query.Set("begin", strconv.FormatInt(begin, 10))
	}

	current := query
	for page := 0; page < maxPages; page++ {
		var records []fillRecord
		if err := c.getJSON(ctx, c.fills, creds, "/api/v5/trade/fills-history", current, &records); err != nil {
			return stats, maxTS, err
		}
		if len(records) == 0 {
			return stats, maxTS, nil
		}

		for _, rec := range records {
			ts := fillTime(rec)
			if ts > maxTS {
				maxTS = ts
			}
			txn, ok := normalizeFill(rec)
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
		// Guard against a misbehaving server looping on the same page.
		oldestTS := fillTime(oldest)
		if oldestTS <= 0 {
			// The guard cannot judge without a timestamp. The real cursor is
			// ID-based (after=BillId) and the maxPages cap bounds the loop,
			// so continue — but say so loudly.
			slog.Error("oldest fill on page lacks usable timestamp; timestamp guard skipped",
				"source", "okx", "leg", "fills", "external_id", oldest.BillId,
				"fill_time", oldest.FillTime, "ts", oldest.Ts)
		} else if oldestTS <= begin {
			return stats, maxTS, nil
		}
		current = url.Values{}
		current.Set("instType", "SPOT")
		current.Set("limit", "100")
		if begin > 0 {
			current.Set("begin", strconv.FormatInt(begin, 10))
		}
		current.Set("after", oldest.BillId)
	}

	slog.Warn(paginationCapMsg, "source", "okx", "leg", "fills", "max_pages", maxPages)
	return stats, maxTS, nil
}

// fillTime prefers the actual execution time, falling back to record time.
func fillTime(rec fillRecord) int64 {
	if rec.FillTime != "" {
		if ts, err := strconv.ParseInt(rec.FillTime, 10, 64); err == nil {
			return ts
		}
	}
	if rec.Ts != "" {
		if ts, err := strconv.ParseInt(rec.Ts, 10, 64); err == nil {
			return ts
		}
	}
	return 0
}

// parseDecimalLogged parses an optional decimal field of an API record.
// Empty input is a legitimate zero. Invalid input is logged loudly — the
// raw record is preserved in RawPayload — and zero is returned: rejecting
// the record would drop a real movement, and sync state advances past it,
// so dedup would block any repair re-fetch.
func parseDecimalLogged(raw, field, externalID, leg string) decimal.Decimal {
	d, err := parseDecimal(raw)
	if err != nil {
		slog.Error("invalid decimal field in source record; using zero",
			"source", "okx", "leg", leg, "field", field, "external_id", externalID,
			"value", raw, "error", err)
		return decimal.Zero
	}
	return d
}

func normalizeFill(rec fillRecord) (models.Transaction, bool) {
	if rec.BillId == "" {
		return models.Transaction{}, false
	}
	ts := fillTime(rec)
	if ts <= 0 {
		slog.Error("record without usable timestamp; rejected",
			"source", "okx", "leg", "fills", "field", "ts", "external_id", rec.BillId,
			"fill_time", rec.FillTime, "ts", rec.Ts)
		return models.Transaction{}, false
	}

	qty, err := decimal.NewFromString(strings.TrimSpace(rec.FillSz))
	if err != nil {
		return models.Transaction{}, false
	}
	price, err := decimal.NewFromString(strings.TrimSpace(rec.FillPx))
	if err != nil {
		return models.Transaction{}, false
	}

	fee := parseDecimalLogged(rec.Fee, "fee", rec.BillId, "fills")

	asset, quote := splitInstId(rec.InstId)

	txn := models.Transaction{
		Source:         "okx",
		Account:        "",
		ExternalID:     rec.BillId,
		Type:           fillType(rec.SubType),
		Asset:          asset,
		Quantity:       qty,
		QuoteCurrency:  quote,
		Price:          price,
		Amount:         price.Mul(qty),
		AmountCurrency: quote,
		Fee:            fee,
		FeeCurrency:    rec.FeeCcy,
		Timestamp:      ts,
		CreatedAt:      time.Now().UnixMilli(),
		UpdatedAt:      time.Now().UnixMilli(),
		Metadata: map[string]string{
			"side":     rec.Side,
			"subType":  rec.SubType,
			"execType": rec.ExecType,
			"tradeId":  rec.TradeId,
			"ordId":    rec.OrdId,
		},
	}
	if raw, err := json.Marshal(rec); err == nil {
		txn.RawPayload = raw
	}
	return txn, true
}

// fillType maps OKX spot subtypes to normalized types. Unmapped subtypes
// are preserved as-is (recorded as OTHER) with metadata intact.
func fillType(subType string) models.TransactionType {
	switch subType {
	case "1", "204":
		return models.TxTypeBuy
	case "2", "205":
		return models.TxTypeSell
	default:
		return models.TxTypeOther
	}
}

func splitInstId(instId string) (asset, quote string) {
	parts := strings.Split(instId, "-")
	if len(parts) < 2 {
		return instId, ""
	}
	return parts[0], strings.Join(parts[1:], "-")
}

// ---------------------------------------------------------------------------
// deposits
// ---------------------------------------------------------------------------

type depositRecord struct {
	Ccy   string `json:"ccy"`
	Chain string `json:"chain"`
	Amt   string `json:"amt"`
	From  string `json:"from"`
	To    string `json:"to"`
	Type  string `json:"type"`
	State string `json:"state"`
	Ts    string `json:"ts"`
	DepId string `json:"depId"`
	TxId  string `json:"txId"`
}

func (c *OkxConnector) syncDeposits(ctx context.Context, creds *credentials, begin int64) (insertStats, int64, error) {
	var stats insertStats
	var maxTS int64

	current := url.Values{}
	current.Set("limit", "100")

	for page := 0; page < maxPages; page++ {
		var pageRecords []depositRecord
		if err := c.getJSON(ctx, c.deposits, creds, "/api/v5/asset/deposit-history", current, &pageRecords); err != nil {
			return stats, maxTS, err
		}
		if len(pageRecords) == 0 {
			return stats, maxTS, nil
		}

		for _, rec := range pageRecords {
			ts, _ := strconv.ParseInt(rec.Ts, 10, 64)
			if ts > maxTS {
				maxTS = ts
			}
			txn, ok := normalizeDeposit(rec)
			if !ok {
				stats.errCount++
				continue
			}
			c.insert(txn, &stats)
		}

		// Reverse-chronological: the last record is the oldest.
		oldest := pageRecords[len(pageRecords)-1]
		if len(pageRecords) < 100 {
			return stats, maxTS, nil
		}
		oldestTS, oldestTSErr := strconv.ParseInt(oldest.Ts, 10, 64)
		if oldestTSErr != nil || oldestTS <= 0 {
			// The `after` cursor is built from this timestamp; without a
			// usable one pagination cannot continue. Stop loudly — older
			// records will be missed until the data is fixed upstream.
			slog.Error("oldest deposit lacks usable timestamp; cannot build after-cursor, stopping leg pagination",
				"source", "okx", "leg", "deposits", "external_id", oldest.DepId,
				"value", oldest.Ts, "error", oldestTSErr)
			return stats, maxTS, nil
		}
		if oldestTS <= begin {
			return stats, maxTS, nil
		}

		// Go back: records earlier than the oldest on this page.
		current = url.Values{}
		current.Set("limit", "100")
		current.Set("after", oldest.Ts)
	}

	slog.Warn(paginationCapMsg, "source", "okx", "leg", "deposits", "max_pages", maxPages)
	return stats, maxTS, nil
}

func normalizeDeposit(rec depositRecord) (models.Transaction, bool) {
	if rec.DepId == "" {
		return models.Transaction{}, false
	}
	ts, err := strconv.ParseInt(rec.Ts, 10, 64)
	if err != nil || ts <= 0 {
		slog.Error("record without usable timestamp; rejected",
			"source", "okx", "leg", "deposits", "field", "ts", "external_id", rec.DepId,
			"value", rec.Ts, "error", err)
		return models.Transaction{}, false
	}
	amt, err := decimal.NewFromString(strings.TrimSpace(rec.Amt))
	if err != nil {
		return models.Transaction{}, false
	}

	txn := models.Transaction{
		Source:         "okx",
		Account:        "",
		ExternalID:     rec.DepId,
		Type:           models.TxTypeDeposit,
		Asset:          rec.Ccy,
		Quantity:       amt,
		QuoteCurrency:  rec.Ccy,
		Price:          decimal.NewFromInt(1),
		Amount:         amt,
		AmountCurrency: rec.Ccy,
		Fee:            decimal.Zero,
		Timestamp:      ts,
		CreatedAt:      time.Now().UnixMilli(),
		UpdatedAt:      time.Now().UnixMilli(),
		Metadata: map[string]string{
			"state": rec.State,
			"type":  rec.Type,
			"chain": rec.Chain,
			"txId":  rec.TxId,
		},
	}
	if raw, err := json.Marshal(rec); err == nil {
		txn.RawPayload = raw
	}
	return txn, true
}

// ---------------------------------------------------------------------------
// withdrawals
// ---------------------------------------------------------------------------

type withdrawalRecord struct {
	Ccy      string `json:"ccy"`
	Chain    string `json:"chain"`
	Amt      string `json:"amt"`
	Fee      string `json:"fee"`
	FeeCcy   string `json:"feeCcy"`
	From     string `json:"from"`
	To       string `json:"to"`
	Type     string `json:"type"`
	State    string `json:"state"`
	Ts       string `json:"ts"`
	WdId     string `json:"wdId"`
	TxId     string `json:"txId"`
	ClientId string `json:"clientId"`
}

func (c *OkxConnector) syncWithdrawals(ctx context.Context, creds *credentials, begin int64) (insertStats, int64, error) {
	var stats insertStats
	var maxTS int64

	current := url.Values{}
	current.Set("limit", "100")

	for page := 0; page < maxPages; page++ {
		var pageRecords []withdrawalRecord
		if err := c.getJSON(ctx, c.withdraw, creds, "/api/v5/asset/withdrawal-history", current, &pageRecords); err != nil {
			return stats, maxTS, err
		}
		if len(pageRecords) == 0 {
			return stats, maxTS, nil
		}

		for _, rec := range pageRecords {
			ts, _ := strconv.ParseInt(rec.Ts, 10, 64)
			if ts > maxTS {
				maxTS = ts
			}
			txn, ok := normalizeWithdrawal(rec)
			if !ok {
				stats.errCount++
				continue
			}
			c.insert(txn, &stats)
		}

		oldest := pageRecords[len(pageRecords)-1]
		if len(pageRecords) < 100 {
			return stats, maxTS, nil
		}
		oldestTS, oldestTSErr := strconv.ParseInt(oldest.Ts, 10, 64)
		if oldestTSErr != nil || oldestTS <= 0 {
			// The `after` cursor is built from this timestamp; without a
			// usable one pagination cannot continue. Stop loudly — older
			// records will be missed until the data is fixed upstream.
			slog.Error("oldest withdrawal lacks usable timestamp; cannot build after-cursor, stopping leg pagination",
				"source", "okx", "leg", "withdrawals", "external_id", oldest.WdId,
				"value", oldest.Ts, "error", oldestTSErr)
			return stats, maxTS, nil
		}
		if oldestTS <= begin {
			return stats, maxTS, nil
		}

		current = url.Values{}
		current.Set("limit", "100")
		current.Set("after", oldest.Ts)
	}

	slog.Warn(paginationCapMsg, "source", "okx", "leg", "withdrawals", "max_pages", maxPages)
	return stats, maxTS, nil
}

func normalizeWithdrawal(rec withdrawalRecord) (models.Transaction, bool) {
	if rec.WdId == "" {
		return models.Transaction{}, false
	}
	ts, err := strconv.ParseInt(rec.Ts, 10, 64)
	if err != nil || ts <= 0 {
		slog.Error("record without usable timestamp; rejected",
			"source", "okx", "leg", "withdrawals", "field", "ts", "external_id", rec.WdId,
			"value", rec.Ts, "error", err)
		return models.Transaction{}, false
	}
	amt, err := decimal.NewFromString(strings.TrimSpace(rec.Amt))
	if err != nil {
		return models.Transaction{}, false
	}

	fee := parseDecimalLogged(rec.Fee, "fee", rec.WdId, "withdrawals")

	txn := models.Transaction{
		Source:         "okx",
		Account:        "",
		ExternalID:     rec.WdId,
		Type:           models.TxTypeWithdrawal,
		Asset:          rec.Ccy,
		Quantity:       amt,
		QuoteCurrency:  rec.Ccy,
		Price:          decimal.NewFromInt(1),
		Amount:         amt,
		AmountCurrency: rec.Ccy,
		Fee:            fee,
		FeeCurrency:    rec.FeeCcy,
		Timestamp:      ts,
		CreatedAt:      time.Now().UnixMilli(),
		UpdatedAt:      time.Now().UnixMilli(),
		Metadata: map[string]string{
			"state":    rec.State,
			"type":     rec.Type,
			"chain":    rec.Chain,
			"txId":     rec.TxId,
			"clientId": rec.ClientId,
		},
	}
	if raw, err := json.Marshal(rec); err == nil {
		txn.RawPayload = raw
	}
	return txn, true
}

// ---------------------------------------------------------------------------
// bills (transfers / other movements â€” last 7 days only)
// ---------------------------------------------------------------------------

type billRecord struct {
	BillId  string `json:"billId"`
	Type    string `json:"type"`
	SubType string `json:"subType"`
	Ts      string `json:"ts"`
	Sz      string `json:"sz"`
	Ccy     string `json:"ccy"`
	Px      string `json:"px"`
	Fee     string `json:"fee"`
	BalChg  string `json:"balChg"`
	From    string `json:"from"`
	To      string `json:"to"`
	Notes   string `json:"notes"`
	InstId  string `json:"instId"`
	OrdId   string `json:"ordId"`
}

func (c *OkxConnector) syncBills(ctx context.Context, creds *credentials, begin int64) (insertStats, int64, error) {
	var stats insertStats
	var maxTS int64

	current := url.Values{}
	current.Set("limit", "100")
	if begin > 0 {
		current.Set("begin", strconv.FormatInt(begin, 10))
	}

	for page := 0; page < maxPages; page++ {
		var pageRecords []billRecord
		if err := c.getJSON(ctx, c.bills, creds, "/api/v5/account/bills", current, &pageRecords); err != nil {
			return stats, maxTS, err
		}
		if len(pageRecords) == 0 {
			return stats, maxTS, nil
		}

		for _, rec := range pageRecords {
			ts, _ := strconv.ParseInt(rec.Ts, 10, 64)
			if ts > maxTS {
				maxTS = ts
			}
			txn, ok := normalizeBill(rec)
			if !ok {
				stats.errCount++
				continue
			}
			c.insert(txn, &stats)
		}

		if len(pageRecords) < 100 {
			return stats, maxTS, nil
		}
		oldest := pageRecords[len(pageRecords)-1]
		oldestTS, _ := strconv.ParseInt(oldest.Ts, 10, 64)
		if oldestTS <= 0 {
			// ID-based cursor (after=BillId): the guard cannot judge without
			// a timestamp — skip it loudly and let maxPages bound the loop.
			slog.Error("oldest bill on page lacks usable timestamp; timestamp guard skipped",
				"source", "okx", "leg", "bills", "external_id", oldest.BillId, "ts", oldest.Ts)
		} else if oldestTS <= begin {
			return stats, maxTS, nil
		}

		current = url.Values{}
		current.Set("limit", "100")
		if begin > 0 {
			current.Set("begin", strconv.FormatInt(begin, 10))
		}
		current.Set("after", oldest.BillId)
	}

	slog.Warn(paginationCapMsg, "source", "okx", "leg", "bills", "max_pages", maxPages)
	return stats, maxTS, nil
}

func normalizeBill(rec billRecord) (models.Transaction, bool) {
	if rec.BillId == "" {
		return models.Transaction{}, false
	}
	ts, err := strconv.ParseInt(rec.Ts, 10, 64)
	if err != nil || ts <= 0 {
		slog.Error("record without usable timestamp; rejected",
			"source", "okx", "leg", "bills", "field", "ts", "external_id", rec.BillId,
			"value", rec.Ts, "error", err)
		return models.Transaction{}, false
	}

	sz := parseDecimalLogged(rec.Sz, "sz", rec.BillId, "bills")

	fee := parseDecimalLogged(rec.Fee, "fee", rec.BillId, "bills")

	txType := models.TxTypeOther
	if rec.Type == "1" {
		txType = models.TxTypeTransfer
	}

	txn := models.Transaction{
		Source:         "okx",
		Account:        "",
		ExternalID:     rec.BillId,
		Type:           txType,
		Asset:          rec.Ccy,
		Quantity:       sz,
		QuoteCurrency:  rec.Ccy,
		Price:          decimal.Zero,
		Amount:         sz,
		AmountCurrency: rec.Ccy,
		Fee:            fee,
		FeeCurrency:    rec.Ccy,
		Timestamp:      ts,
		CreatedAt:      time.Now().UnixMilli(),
		UpdatedAt:      time.Now().UnixMilli(),
		Metadata: map[string]string{
			"billType": rec.Type,
			"subType":  rec.SubType,
			"from":     rec.From,
			"to":       rec.To,
			"instId":   rec.InstId,
			"ordId":    rec.OrdId,
			"notes":    rec.Notes,
		},
	}
	if raw, err := json.Marshal(rec); err == nil {
		txn.RawPayload = raw
	}
	return txn, true
}
