package okx

import (
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/shopspring/decimal"

	"github.com/example/wealthfolio-sync/internal/database"
	"github.com/example/wealthfolio-sync/internal/models"
)

// ArchiveImportResult reports the outcome of one ImportQuarter call.
type ArchiveImportResult struct {
	Year, Quarter string
	FileBytes     int
	KeptFile      string
	Rows          int
	TradeRows     int
	NonTradeRows  int
	Inserted      int
	Duplicates    int
	Skipped       int
	Failed        int
}

// ImportOptions controls one ImportQuarter call.
type ImportOptions struct {
	// IncludeOthers inserts non-trade bills (fees, deposits, withdrawals,
	// transfers) as well as trades. Not recommended: rows already in the
	// database were imported from the regular bills endpoint and use the
	// same billId, so re-importing can double-insert.
	IncludeOthers bool
	// SkipApply skips the POST apply step and polls the GET directly,
	// assuming the archive file already exists. Saves apply quota when
	// re-running.
	SkipApply bool
	// KeepFile, when non-empty, is a path the decompressed CSV is written
	// to before parsing (for inspection). The path is reported on the
	// result as KeptFile.
	KeepFile string
	// DryRun parses and counts rows but inserts nothing. Inserted is the
	// number of rows that would have been inserted (duplicates cannot be
	// distinguished without the database).
	DryRun bool
}

// archivePollingInterval is how often the archive file is checked while it is
// being generated. The docs suggest checking after two hours; polling every
// ten minutes is nowhere near the 10 req/2s limit.
const archivePollingInterval = 10 * time.Minute

// archiveMaxWait bounds how long ImportQuarter waits for the file to be
// generated. The docs warn that under peak load generation may take longer,
// so after this point the caller should re-run the importer later.
const archiveMaxWait = 3 * time.Hour

var (
	archiveYearRe    = regexp.MustCompile(`^\d{4}$`)
	archiveQuarterRe = regexp.MustCompile(`^Q[1-4]$`)
)

// ImportQuarter downloads the quarterly bills-history archive for year+quarter
// (past quarters only) and inserts the trade-fill rows it contains (subTypes
// 1/2 and 204/205 — buy/sell and block-trade buy/sell). Rows with other
// subTypes are skipped unless opts.IncludeOthers is true. Duplicate rows (same
// billId) are reported, not inserted. Unified account only.
func (c *OkxConnector) ImportQuarter(ctx context.Context, year, quarter string, opts ImportOptions) (ArchiveImportResult, error) {
	res := ArchiveImportResult{Year: year, Quarter: quarter}

	if !archiveYearRe.MatchString(year) {
		return res, fmt.Errorf("invalid year %q: expected a 4 digit year", year)
	}
	if !archiveQuarterRe.MatchString(quarter) {
		return res, fmt.Errorf("invalid quarter %q: expected Q1, Q2, Q3 or Q4", quarter)
	}
	now := c.now().UTC()
	currentQuarter := (int(now.Month())-1)/3 + 1
	yearNum, _ := strconv.Atoi(year)
	if yearNum > now.Year() {
		return res, fmt.Errorf("unsupported quarter %s-%s: the archive only covers past quarters", year, quarter)
	}
	if yearNum == now.Year() && quarter >= "Q"+strconv.Itoa(currentQuarter) {
		return res, fmt.Errorf("unsupported quarter %s-%s: the current quarter is not available through the archive (it covers past quarters only)", year, quarter)
	}

	creds, err := c.credentials()
	if err != nil {
		return res, err
	}

	fileHref, err := c.prepareArchiveFile(ctx, creds, year, quarter, opts.SkipApply)
	if err != nil {
		return res, err
	}

	data, err := c.downloadArchiveFile(ctx, fileHref)
	if err != nil {
		return res, err
	}
	res.FileBytes = len(data)

	if opts.KeepFile != "" {
		if err := os.MkdirAll(filepath.Dir(opts.KeepFile), 0o755); err != nil {
			return res, fmt.Errorf("create keep-file directory: %w", err)
		}
		if err := os.WriteFile(opts.KeepFile, data, 0o644); err != nil {
			return res, fmt.Errorf("write keep-file: %w", err)
		}
		res.KeptFile = opts.KeepFile
	}

	rows, err := parseQuarterCSV(data)
	if err != nil {
		return res, err
	}

	// Conversion legs (subTypes 320/321) arrive in pairs; merge them into
	// one transaction per conversion. Everything else flows through the
	// regular row path.
	mergedTxns, leftover := mergeConversions(rows)
	res.Rows = len(rows)

	for _, txn := range mergedTxns {
		res.TradeRows++
		i, d, f := insertAfterRowCounts(txn, c, opts)
		res.Inserted += i
		res.Duplicates += d
		res.Failed += f
	}

	for _, row := range leftover {
		isTrade := isTradeSubType(row.SubType)
		if isTrade {
			res.TradeRows++
		} else {
			res.NonTradeRows++
		}
		if !isTrade && !opts.IncludeOthers {
			res.Skipped++
			continue
		}
		txn, ok := rowTransaction(row)
		if !ok {
			res.Skipped++
			continue
		}
		i, d, f := insertAfterRowCounts(txn, c, opts)
		res.Inserted += i
		res.Duplicates += d
		res.Failed += f
	}

	return res, nil
}

// mergeConversions folds paired conversion legs (subTypes 320/321, sharing a
// tradeId) into one transaction per conversion. Legs that cannot be safely
// merged are forwarded via the returned leftover slice (they then flow
// through the regular row path and are skipped by the default filter).
func mergeConversions(rows []archiveRow) (converted []models.Transaction, leftover []archiveRow) {
	type convKey struct{ tradeID, ts string }
	groups := map[convKey][]archiveRow{}
	order := []convKey{}

	for _, row := range rows {
		if row.SubType != "320" && row.SubType != "321" {
			leftover = append(leftover, row)
			continue
		}
		if row.TradeID == "" || row.Ts == "" {
			leftover = append(leftover, row)
			continue
		}
		k := convKey{tradeID: row.TradeID, ts: row.Ts}
		if _, seen := groups[k]; !seen {
			order = append(order, k)
		}
		groups[k] = append(groups[k], row)
	}

	for _, k := range order {
		legs := groups[k]
		txn, ok := mergeConversionLegs(legs)
		if !ok {
			leftover = append(leftover, legs...)
			continue
		}
		converted = append(converted, txn)
	}
	return converted, leftover
}

// mergeConversionLegs builds the trade transaction for one conversion from
// its two paired legs. The legs share tradeId, ts, ordId and settleBlk; the
// asset leg carries the received/sent quantity and is the direction source.
func mergeConversionLegs(legs []archiveRow) (models.Transaction, bool) {
	if len(legs) < 2 {
		return models.Transaction{}, false
	}
	instID := legs[0].InstId
	for _, leg := range legs[1:] {
		if leg.InstId != instID {
			return models.Transaction{}, false
		}
	}
	parts := strings.Split(instID, "-")
	if len(parts) < 2 || strings.ToUpper(parts[len(parts)-1]) != "CONVERT" {
		return models.Transaction{}, false
	}
	asset := parts[0]
	quote := parts[len(parts)-2]

	var assetLeg, quoteLeg *archiveRow
	for i := range legs {
		if legs[i].Ccy == asset && assetLeg == nil {
			assetLeg = &legs[i]
		}
		if legs[i].Ccy == quote && quoteLeg == nil {
			quoteLeg = &legs[i]
		}
	}
	if assetLeg == nil || quoteLeg == nil {
		return models.Transaction{}, false
	}

	qty, err := decimal.NewFromString(strings.TrimSpace(assetLeg.Sz))
	if err != nil || qty.IsZero() {
		return models.Transaction{}, false
	}
	price, err := decimal.NewFromString(strings.TrimSpace(assetLeg.Px))
	if err != nil {
		return models.Transaction{}, false
	}
	balChg, err := decimal.NewFromString(strings.TrimSpace(assetLeg.BalChg))
	if err != nil || balChg.Sign() == 0 {
		return models.Transaction{}, false
	}
	ts := parseInt(assetLeg.FillTime)
	if ts == 0 {
		ts = parseInt(assetLeg.Ts)
	}
	if ts == 0 {
		return models.Transaction{}, false
	}
	// Amount is the actual quote spent, per the quote leg; fall back to qty*price.
	amount, err := decimal.NewFromString(strings.TrimSpace(quoteLeg.Sz))
	if err != nil || amount.IsZero() {
		amount = price.Mul(qty)
	}
	fee, err := parseDecimal(quoteLeg.Fee)
	if err != nil {
		return models.Transaction{}, false
	}

	txType := models.TxTypeBuy
	if balChg.Sign() < 0 {
		txType = models.TxTypeSell
	}

	txn := models.Transaction{
		Source:         "okx",
		Account:        "",
		ExternalID:     assetLeg.TradeID,
		Type:           txType,
		Asset:          asset,
		Quantity:       qty,
		QuoteCurrency:  quote,
		Price:          price,
		Amount:         amount.Abs(),
		AmountCurrency: quote,
		Fee:            fee.Abs(),
		FeeCurrency:    quote,
		Timestamp:      ts,
		CreatedAt:      time.Now().UnixMilli(),
		UpdatedAt:      time.Now().UnixMilli(),
		Metadata: map[string]string{
			"side":       strings.ToLower(string(txType)),
			"subType":    assetLeg.SubType,
			"execType":   assetLeg.ExecType,
			"tradeId":    assetLeg.TradeID,
			"conversion": "true",
		},
	}
	if raw, err := json.Marshal(map[string]any{"legs": legs}); err == nil {
		txn.RawPayload = raw
	}
	return txn, true
}

// insertAfterRowCounts counts the outcome of a single insert attempt,
// honoring the dry-run mode (where the transaction is counted as inserted
// without touching the database).
func insertAfterRowCounts(txn models.Transaction, c *OkxConnector, opts ImportOptions) (inserted, duplicates, failed int) {
	if opts.DryRun {
		return 1, 0, 0
	}
	insertedOK, err := database.InsertTransaction(c.db, txn)
	if err != nil {
		slog.Error("failed to insert archive transaction", "source", txn.Source, "external_id", txn.ExternalID, "err", err)
		return 0, 0, 1
	}
	if insertedOK {
		return 1, 0, 0
	}
	return 0, 1, 0
}

// prepareArchiveFile applies for the quarter's archive file and returns its
// download link, waiting for generation if needed.
func (c *OkxConnector) prepareArchiveFile(ctx context.Context, creds *credentials, year, quarter string, skipApply bool) (string, error) {
	needPoll := true

	if !skipApply {
		body := fmt.Sprintf(`{"year":%q,"quarter":%q}`, year, quarter)

		var applyData []struct {
			Result string `json:"result"`
			Ts     string `json:"ts"`
		}
		// Applying counts against the 12-requests-per-day limit. The file
		// only needs to be applied once per quarter.
		if err := c.postJSON(ctx, creds, "/api/v5/account/bills-history-archive", url.Values{}, []byte(body), &applyData); err != nil {
			return "", fmt.Errorf("apply bills archive: %w", err)
		}

		if len(applyData) > 0 && applyData[0].Result == "true" {
			slog.Info("archive file already exists", "year", year, "quarter", quarter)
			needPoll = false
		} else {
			slog.Info("archive file is being generated, waiting", "year", year, "quarter", quarter, "poll_interval", archivePollingInterval.String())
		}
	}

	if !needPoll {
		href, state, err := c.archiveFileState(ctx, creds, year, quarter)
		if err != nil {
			return "", fmt.Errorf("fetch archive file: %w", err)
		}
		if state != "finished" {
			return "", fmt.Errorf("archive file for %s-%s is not ready (state=%s)", year, quarter, state)
		}
		return href, nil
	}

	deadline := time.Now().Add(archiveMaxWait)
	for {
		href, state, err := c.archiveFileState(ctx, creds, year, quarter)
		if err != nil {
			return "", fmt.Errorf("check archive file: %w", err)
		}
		switch state {
		case "finished":
			return href, nil
		case "failed":
			return "", fmt.Errorf("archive file for %s-%s failed to generate — apply again (this may indicate the file is unavailable for this quarter or account type)", year, quarter)
		}
		if time.Now().After(deadline) {
			return "", fmt.Errorf("archive file for %s-%s is still generating after %s — re-run the importer later", year, quarter, archiveMaxWait)
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(archivePollingInterval):
		}
		slog.Debug("archive file still generating", "year", year, "quarter", quarter, "state", state)
	}
}

// archiveFileState returns (fileHref, state, error) for the quarter's archive file.
func (c *OkxConnector) archiveFileState(ctx context.Context, creds *credentials, year, quarter string) (string, string, error) {
	query := url.Values{}
	query.Set("year", year)
	query.Set("quarter", quarter)

	var data []struct {
		FileHref string `json:"fileHref"`
		State    string `json:"state"`
		Ts       string `json:"ts"`
	}
	if err := c.getJSON(ctx, c.archive, creds, "/api/v5/account/bills-history-archive", query, &data); err != nil {
		return "", "", err
	}
	if len(data) == 0 {
		return "", "", fmt.Errorf("empty archive response")
	}
	return data[0].FileHref, data[0].State, nil
}

// newPostRequest builds a signed POST request. The signature covers the raw
// body, so it must never be reused across payloads.
func (c *OkxConnector) newPostRequest(ctx context.Context, creds *credentials, path string, query url.Values, body []byte) (*http.Request, error) {
	timestamp := c.now().UTC().Format("2006-01-02T15:04:05.000Z07:00")
	fullPath := requestPath(path, query)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+fullPath, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("OK-ACCESS-KEY", creds.key)
	req.Header.Set("OK-ACCESS-SIGN", base64.StdEncoding.EncodeToString(hmacSHA256(creds.secret, timestamp+http.MethodPost+fullPath+string(body))))
	req.Header.Set("OK-ACCESS-TIMESTAMP", timestamp)
	req.Header.Set("OK-ACCESS-PASSPHRASE", creds.passphrase)
	req.Header.Set("Accept", "application/json")
	return req, nil
}

func (c *OkxConnector) postJSON(ctx context.Context, creds *credentials, path string, query url.Values, body []byte, out interface{}) error {
	resp, err := c.archive.Do(ctx, func() (*http.Request, error) {
		return c.newPostRequest(ctx, creds, path, query, body)
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 32*1024*1024))
	if err != nil {
		return fmt.Errorf("read response body: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("OKX API error: HTTP %s", resp.Status)
	}
	return decodeEnvelope(respBody, out)
}

// downloadArchiveFile downloads the archive file and decompresses it. The
// published format has not been documented by OKX; the real file arrives as a
// zip holding the CSV (with gzip and plain-CSV variants also accepted). The
// link is signed and expires in about 5.5 hours; it must not be shared.
func (c *OkxConnector) downloadArchiveFile(ctx context.Context, fileHref string) ([]byte, error) {
	client := &http.Client{Timeout: 5 * time.Minute}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fileHref, nil)
	if err != nil {
		return nil, fmt.Errorf("build download request: %w", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("download archive file: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("download archive file: HTTP %s", resp.Status)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 256*1024*1024))
	if err != nil {
		return nil, fmt.Errorf("read archive file: %w", err)
	}
	if len(data) >= 2 && data[0] == 0x1f && data[1] == 0x8b {
		r, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			return nil, fmt.Errorf("open gzip archive: %w", err)
		}
		decompressed, err := io.ReadAll(io.LimitReader(r, 256*1024*1024))
		r.Close()
		if err != nil {
			return nil, fmt.Errorf("decompress archive file: %w", err)
		}
		data = decompressed
	} else if len(data) >= 4 && string(data[:4]) == "PK\x03\x04" {
		csvData, err := extractCSVFromZip(data)
		if err != nil {
			return nil, fmt.Errorf("unzip archive file: %w", err)
		}
		data = csvData
	}
	// Note: a gzip container wrapping a zip has not occurred in the real
	// runs and is out of scope.
	return data, nil
}

// extractCSVFromZip returns the contents of the first .csv entry in a zip
// archive. The archive wraps the file in a zip with one CSV entry.
func extractCSVFromZip(data []byte) ([]byte, error) {
	r, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, fmt.Errorf("open zip: %w", err)
	}
	for _, f := range r.File {
		if strings.HasSuffix(strings.ToLower(f.Name), ".csv") {
			rc, err := f.Open()
			if err != nil {
				return nil, fmt.Errorf("open zip entry %s: %w", f.Name, err)
			}
			defer rc.Close()
			csvData, err := io.ReadAll(io.LimitReader(rc, 256*1024*1024))
			if err != nil {
				return nil, fmt.Errorf("read zip entry %s: %w", f.Name, err)
			}
			return csvData, nil
		}
	}
	return nil, fmt.Errorf("zip archive contains no CSV entry")
}

// archiveRow is one parsed CSV row of the quarterly archive file.
type archiveRow struct {
	BillID   string
	SubType  string
	Ts       string
	FillTime string
	Sz       string
	Px       string
	Fee      string
	Ccy      string
	InstId   string
	InstType string
	ExecType string
	BalChg   string
	TradeID  string
}

var knownArchiveColumns = map[string]bool{
	"insttype": true, "billid": true, "subtype": true, "ts": true, "balchg": true,
	"posbalchg": true, "bal": true, "posbal": true, "sz": true, "px": true,
	"ccy": true, "pnl": true, "fee": true, "mgnmode": true, "instid": true,
	"ordid": true, "exectype": true, "interest": true, "tag": true,
	"filltime": true, "tradeid": true, "clordid": true, "fillidxpx": true,
	"fillmarkpx": true, "fillpxvol": true, "fillpxusd": true, "fillmarkvol": true,
	"fillfwdpx": true,
}

// parseQuarterCSV decodes the decompressed archive CSV. The header row is
// detected by recognizable column names, so the file's column order does not
// matter. Must be provided the decompressed contents.
func parseQuarterCSV(data []byte) ([]archiveRow, error) {
	// The archive file is not strictly RFC 4180: the real file contains
	// bare quotes inside cells, so allow them and tolerate a leading BOM.
	data = bytes.TrimPrefix(data, []byte("\xef\xbb\xbf"))

	r := csv.NewReader(bytes.NewReader(data))
	r.TrimLeadingSpace = true
	r.FieldsPerRecord = -1
	r.LazyQuotes = true

	rows, err := r.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("parse archive CSV: %w", err)
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("archive CSV is empty")
	}

	headerIdx := -1
	colIdx := map[string]int{}
	for i := 0; i < len(rows) && i < 3; i++ {
		matches := 0
		for _, cell := range rows[i] {
			key := strings.ToLower(strings.TrimSpace(cell))
			if knownArchiveColumns[key] {
				matches++
			}
		}
		if matches >= 2 {
			headerIdx = i
			for j, cell := range rows[i] {
				key := strings.ToLower(strings.TrimSpace(cell))
				if knownArchiveColumns[key] {
					colIdx[key] = j
				}
			}
			break
		}
	}
	if headerIdx < 0 {
		return nil, fmt.Errorf("archive CSV has no recognizable header row (first row: %q)", strings.Join(rows[0], ","))
	}

	out := make([]archiveRow, 0, len(rows)-headerIdx-1)
	for i := headerIdx + 1; i < len(rows); i++ {
		row := rows[i]
		if len(row) == 0 {
			continue
		}
		get := func(key string) string {
			j, ok := colIdx[key]
			if !ok || j >= len(row) {
				return ""
			}
			// The archive wraps large integer ids (billId, tradeId, ordId,
			// clOrdId) in single quotes for spreadsheets; keep the raw value.
			return strings.TrimSpace(strings.Trim(row[j], "'"))
		}
		out = append(out, archiveRow{
			BillID:   get("billid"),
			SubType:  get("subtype"),
			Ts:       get("ts"),
			FillTime: get("filltime"),
			Sz:       get("sz"),
			Px:       get("px"),
			Fee:      get("fee"),
			Ccy:      get("ccy"),
			InstId:   get("instid"),
			InstType: get("insttype"),
			ExecType: get("exectype"),
			BalChg:   get("balchg"),
			TradeID:  get("tradeid"),
		})
	}
	return out, nil
}

// isTradeSubType reports whether a bill subtype is a spot trade fill.
func isTradeSubType(subType string) bool {
	switch subType {
	case "1", "2", "204", "205":
		return true
	}
	return false
}

// parseDecimal parses a decimal string. Empty input is a legitimate zero;
// invalid input is an error so callers can reject the row instead of
// silently writing zero.
func parseDecimal(raw string) (decimal.Decimal, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return decimal.Zero, nil
	}
	return decimal.NewFromString(raw)
}

// parseInt parses an integer, returning 0 for empty or invalid input.
func parseInt(raw string) int64 {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0
	}
	return n
}

// rowTransaction converts one parsed CSV row into a Transaction. ok is false
// when the row cannot be converted (missing bill ID or timestamp, or
// unparseable quantity/price/fee).
func rowTransaction(row archiveRow) (models.Transaction, bool) {
	if row.BillID == "" {
		return models.Transaction{}, false
	}

	ts := parseInt(row.FillTime)
	if ts == 0 {
		ts = parseInt(row.Ts)
	}
	if ts == 0 {
		return models.Transaction{}, false
	}

	if isTradeSubType(row.SubType) {
		if row.Sz == "" || row.Px == "" {
			return models.Transaction{}, false
		}
		qty, err := decimal.NewFromString(strings.TrimSpace(row.Sz))
		if err != nil {
			return models.Transaction{}, false
		}
		price, err := decimal.NewFromString(strings.TrimSpace(row.Px))
		if err != nil {
			return models.Transaction{}, false
		}
		fee, err := parseDecimal(row.Fee)
		if err != nil {
			return models.Transaction{}, false
		}
		asset, quote := splitInstId(row.InstId)
		txn := models.Transaction{
			Source:         "okx",
			Account:        "",
			ExternalID:     row.BillID,
			Type:           fillType(row.SubType),
			Asset:          asset,
			Quantity:       qty,
			QuoteCurrency:  quote,
			Price:          price,
			Amount:         price.Mul(qty),
			AmountCurrency: quote,
			Fee:            fee,
			FeeCurrency:    "",
			Timestamp:      ts,
			CreatedAt:      time.Now().UnixMilli(),
			UpdatedAt:      time.Now().UnixMilli(),
			Metadata: map[string]string{
				"subType":  row.SubType,
				"execType": row.ExecType,
				"tradeId":  row.TradeID,
				"instId":   row.InstId,
				"instType": row.InstType,
				"fillTime": row.FillTime,
			},
		}
		txn.RawPayload, _ = json.Marshal(row)
		return txn, true
	}

	// Non-trade bills, mirroring the connector's normalizeBill. Corrupt
	// decimal fields reject the row instead of silently zeroing it.
	sz, err := parseDecimal(row.Sz)
	if err != nil {
		return models.Transaction{}, false
	}
	fee, err := parseDecimal(row.Fee)
	if err != nil {
		return models.Transaction{}, false
	}
	txn := models.Transaction{
		Source:         "okx",
		Account:        "",
		ExternalID:     row.BillID,
		Type:           models.TxTypeOther,
		Asset:          row.Ccy,
		Quantity:       sz,
		QuoteCurrency:  row.Ccy,
		Price:          decimal.Zero,
		Amount:         sz,
		AmountCurrency: row.Ccy,
		Fee:            fee,
		FeeCurrency:    row.Ccy,
		Timestamp:      ts,
		CreatedAt:      time.Now().UnixMilli(),
		UpdatedAt:      time.Now().UnixMilli(),
		Metadata: map[string]string{
			"subType":  row.SubType,
			"instId":   row.InstId,
			"instType": row.InstType,
		},
	}
	txn.RawPayload, _ = json.Marshal(row)
	return txn, true
}
