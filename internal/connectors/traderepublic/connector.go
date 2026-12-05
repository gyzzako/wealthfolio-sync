// Package traderepublic implements the Trade Republic file-based importer.
// It reads CSV exports dropped into TRADE_REPUBLIC_IMPORT_DIR — it never
// calls an unofficial API.
//
// Deduplication is two-level:
//  1. import_files tracks file hashes (sha256) so an already-processed file
//     is skipped entirely.
//  2. database transactions are unique on (source, account, external_id);
//     a transaction already in the database is a duplicate, not an error.
package traderepublic

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/shopspring/decimal"

	"github.com/gyzzako/wealthfolio-sync/internal/connectors"
	"github.com/gyzzako/wealthfolio-sync/internal/database"
	"github.com/gyzzako/wealthfolio-sync/internal/models"
)

// TradeRepublicConnector processes CSV exports.
// It reads TRADE_REPUBLIC_IMPORT_DIR, falling back to <DATA_DIR>/import/traderepublic.
type TradeRepublicConnector struct {
	db     *database.DB
	dryRun bool
}

// New returns a Trade Republic connector, where dryRun reports what would be
// imported without writing anything (no transactions, no import_file row,
// no sync state, no file is marked processed).
func New(db *database.DB, dryRun bool) *TradeRepublicConnector {
	return &TradeRepublicConnector{db: db, dryRun: dryRun}
}

func (c *TradeRepublicConnector) Name() string {
	return "traderepublic"
}

// requiredColumns are the CSV columns this importer needs to normalize a row.
// account_type is intentionally optional: it is the account identifier when
// present, but is not part of the spec's minimum contract.
var requiredColumns = []string{
	"datetime",
	"type",
	"asset_class",
	"symbol",
	"shares",
	"price",
	"amount",
	"fee",
	"tax",
	"currency",
	"transaction_id",
}

func (c *TradeRepublicConnector) Sync(
	ctx context.Context,
	state connectors.SyncState,
) (connectors.SyncResult, error) {
	importDir := os.Getenv("TRADE_REPUBLIC_IMPORT_DIR")
	if importDir == "" {
		if dataDir := os.Getenv("DATA_DIR"); dataDir != "" {
			importDir = filepath.Join(dataDir, "import", "traderepublic")
		}
	}
	if importDir == "" {
		return connectors.SyncResult{}, nil
	}

	files, err := filepath.Glob(filepath.Join(importDir, "*.csv"))
	if err != nil {
		return connectors.SyncResult{}, err
	}

	totalNew, totalDup, totalErr := 0, 0, 0
	totalByType := map[string]int{}
	maxTimestamp := 0

	for _, f := range files {
		if err := ctx.Err(); err != nil {
			return connectors.SyncResult{
				NewCount:   totalNew,
				Duplicates: totalDup,
				Errors:     totalErr,
				ByType:     totalByType,
			}, err
		}

		fileResult := c.processFile(ctx, f)
		totalNew += fileResult.new
		totalDup += fileResult.dup
		totalErr += fileResult.err
		for typ, n := range fileResult.byType {
			totalByType[typ] += n
		}
		if fileResult.maxTS > maxTimestamp {
			maxTimestamp = fileResult.maxTS
		}
	}

	// Persist sync state: last-successful scan and the max timestamp seen.
	// In dry-run mode the state is not advanced — the next real run must
	// re-scan the window from the durable cursor.
	if !c.dryRun {
		newState := connectors.SyncState{
			Source:        "traderepublic",
			LastSync:      time.Now().UnixMilli(),
			LastTimestamp: int64(maxTimestamp),
		}
		if err := database.UpsertSyncState(c.db, newState); err != nil {
			slog.Error("failed to upsert Trade Republic sync state", "err", err)
		}
	}

	return connectors.SyncResult{
		NewCount:   totalNew,
		Duplicates: totalDup,
		Errors:     totalErr,
		ByType:     totalByType,
	}, nil
}

// fileResult holds one file's outcome: per-file counters, the transactions
// imported (or, in dry-run mode, would be imported) per type, and the max
// source timestamp seen.
type fileResult struct {
	new, dup, err int
	byType        map[string]int
	maxTS         int
}

// processFile imports one CSV file, returning the per-file counters, the
// transaction breakdown per type, and the max source timestamp seen.
func (c *TradeRepublicConnector) processFile(ctx context.Context, filePath string) fileResult {
	info, err := os.Stat(filePath)
	if err != nil {
		slog.Error("failed to stat Trade Republic file", "file", filePath, "err", err)
		return fileResult{err: 1}
	}

	data, err := os.ReadFile(filePath)
	if err != nil {
		slog.Error("failed to read Trade Republic file", "file", filePath, "err", err)
		return fileResult{err: 1}
	}

	sum := sha256.Sum256(data)
	sha := hex.EncodeToString(sum[:])

	// Skip files that were fully processed. Partially-failed files are
	// re-imported on the next run so failed rows get a chance to retry;
	// already-imported rows become duplicates, not errors.
	var status string
	err = c.db.QueryRow(
		"SELECT status FROM import_files WHERE sha256=?",
		sha,
	).Scan(&status)
	if err == nil && status == "processed" {
		return fileResult{}
	}

	// Parse CSV. Trade Republic exports appear in either comma or semicolon
	// delimiter form; try comma first and fall back to semicolon when the
	// comma-parsed header is missing required columns (a semicolon file
	// parses as a single column).
	var r *csv.Reader
	var header []string
	for _, delim := range []rune{',', ';'} {
		r = csv.NewReader(bytes.NewReader(data))
		r.Comma = delim
		r.FieldsPerRecord = -1
		h, err := r.Read()
		if err != nil {
			continue
		}
		idx := make(map[string]int, len(h))
		for i, name := range h {
			idx[strings.ToLower(strings.TrimSpace(name))] = i
		}
		ok := true
		for _, column := range requiredColumns {
			if _, present := idx[column]; !present {
				ok = false
				break
			}
		}
		if !ok {
			continue
		}
		header = h
		break
	}
	if header == nil {
		slog.Error("failed to read Trade Republic CSV header (comma and semicolon forms both failed)", "file", filePath)
		return fileResult{err: 1}
	}

	// Map CSV column names to indexes.
	idx := make(map[string]int, len(header))
	for i, h := range header {
		idx[strings.ToLower(strings.TrimSpace(h))] = i
	}

	rows, err := r.ReadAll()
	if err != nil {
		slog.Error("failed to read Trade Republic CSV rows", "file", filePath, "err", err)
		return fileResult{err: 1}
	}

	fileNew, fileDup, fileErr := 0, 0, 0
	var fileMaxTS int
	var fileByType map[string]int

	for rowNum, row := range rows {
		if err := ctx.Err(); err != nil {
			// Cancelled mid-file: return what we have so far.
			if !c.dryRun {
				c.recordImportFile(filePath, sha, info, rows, fileNew, fileDup, fileErr, fileMaxTS)
			}
			return fileResult{fileNew, fileDup, fileErr, fileByType, fileMaxTS}
		}

		ix := idxOf(idx, row)
		if ix == nil {
			fileErr++
			slog.Error("invalid Trade Republic CSV row", "file", filePath, "row", rowNum+2, "columns", len(row), "expected", len(header))
			continue
		}

		rawType := strings.ToUpper(strings.TrimSpace(row[ix["type"]]))

		ts, err := parseDateTime(row[ix["datetime"]])
		if err != nil {
			fileErr++
			slog.Error("failed to parse Trade Republic datetime", "file", filePath, "row", rowNum+2, "value", row[ix["datetime"]], "err", err)
			continue
		}

		qty, err := parseOptionalNumeric(row[ix["shares"]])
		if err != nil {
			fileErr++
			slog.Error("failed to parse Trade Republic shares", "file", filePath, "row", rowNum+2, "value", row[ix["shares"]], "err", err)
			continue
		}

		price, err := parseOptionalNumeric(row[ix["price"]])
		if err != nil {
			fileErr++
			slog.Error("failed to parse Trade Republic price", "file", filePath, "row", rowNum+2, "value", row[ix["price"]], "err", err)
			continue
		}

		amt, err := parseOptionalNumeric(row[ix["amount"]])
		if err != nil {
			fileErr++
			slog.Error("failed to parse Trade Republic amount", "file", filePath, "row", rowNum+2, "value", row[ix["amount"]], "err", err)
			continue
		}

		txnType := normalizeType(rawType)
		if strings.HasPrefix(rawType, "CARD_TRANSACTION") {
			// Card rows arrive with the raw source sign: a negative amount is
			// money out (card spending), a positive amount is money back
			// (a refund). Map outflow to WITHDRAWAL and inflow to DEPOSIT.
			if amt.IsNegative() {
				txnType = models.TxTypeWithdrawal
			} else if amt.IsPositive() {
				txnType = models.TxTypeDeposit
			} else {
				txnType = models.TxTypeOther
			}
		}

		fee, err := parseOptionalNumeric(row[ix["fee"]])
		if err != nil {
			fileErr++
			slog.Error("failed to parse Trade Republic fee", "file", filePath, "row", rowNum+2, "value", row[ix["fee"]], "err", err)
			continue
		}

		currency := strings.TrimSpace(row[ix["currency"]])
		if currency == "" {
			fileErr++
			slog.Error("missing Trade Republic currency", "file", filePath, "row", rowNum+2)
			continue
		}

		// account_type is optional; use it when present, otherwise leave the
		// account empty so dedup still applies via external_id.
		account := ""
		if pos, ok := idx["account_type"]; ok && pos < len(row) {
			account = strings.TrimSpace(row[pos])
		}

		// description is optional; keep it as the row's label.
		description := ""
		if pos, ok := idx["description"]; ok && pos < len(row) {
			description = strings.TrimSpace(row[pos])
		}

		txn := models.Transaction{
			Source:         "traderepublic",
			Account:        account,
			ExternalID:     strings.TrimSpace(row[ix["transaction_id"]]),
			Type:           txnType,
			Asset:          strings.TrimSpace(row[ix["symbol"]]),
			Quantity:       qty,
			QuoteCurrency:  currency,
			Price:          price,
			Amount:         amt,
			AmountCurrency: currency,
			Fee:            fee,
			FeeCurrency:    currency,
			Timestamp:      ts.UnixMilli(),
			CreatedAt:      time.Now().UnixMilli(),
			UpdatedAt:      time.Now().UnixMilli(),
			Metadata: map[string]string{
				"asset_class": strings.TrimSpace(row[ix["asset_class"]]),
				"tax":         strings.TrimSpace(row[ix["tax"]]),
			},
		}
		if description != "" {
			txn.Metadata["description"] = description
		}

		if txn.ExternalID == "" {
			fileErr++
			slog.Error("missing Trade Republic transaction_id", "file", filePath, "row", rowNum+2)
			continue
		}

		if c.dryRun {
			exists, err := database.TransactionExists(c.db, txn.Source, txn.Account, txn.ExternalID)
			if err != nil {
				fileErr++
				slog.Error("failed to check Trade Republic transaction existence", "file", filePath, "row", rowNum+2, "transaction_id", txn.ExternalID, "err", err)
				continue
			}
			if exists {
				fileDup++
			} else {
				fileNew++
				if txn.Type != "" {
					if fileByType == nil {
						fileByType = map[string]int{}
					}
					fileByType[string(txn.Type)]++
				}
			}
			if ts.UnixMilli() > int64(fileMaxTS) {
				fileMaxTS = int(ts.UnixMilli())
			}
			continue
		}

		inserted, err := database.InsertTransaction(c.db, txn)
		if err != nil {
			fileErr++
			slog.Error("failed to insert Trade Republic transaction", "file", filePath, "row", rowNum+2, "transaction_id", txn.ExternalID, "err", err)
			continue
		}
		if inserted {
			fileNew++
			if txn.Type != "" {
				if fileByType == nil {
					fileByType = map[string]int{}
				}
				fileByType[string(txn.Type)]++
			}
		} else {
			fileDup++
		}

		if ts.UnixMilli() > int64(fileMaxTS) {
			fileMaxTS = int(ts.UnixMilli())
		}
	}

	// Do not mark the file as processed in dry-run mode: it is not safe to
	// advance the processed marker without having actually imported it.
	if !c.dryRun {
		c.recordImportFile(filePath, sha, info, rows, fileNew, fileDup, fileErr, fileMaxTS)
	}
	return fileResult{fileNew, fileDup, fileErr, fileByType, fileMaxTS}
}

func (c *TradeRepublicConnector) recordImportFile(filePath, sha string, info os.FileInfo, rows [][]string, newCount, dupCount, errCount, maxTS int) {
	status := "processed"
	if errCount > 0 {
		status = "partial"
	}

	// Replace any previous record for the same file contents (sha256) so
	// re-processing produces a single row per file hash.
	if _, err := c.db.Exec(`DELETE FROM import_files WHERE sha256=?`, sha); err != nil {
		slog.Error("failed to clear Trade Republic import record", "file", filePath, "err", err)
	}

	_, err := c.db.Exec(
		`INSERT INTO import_files
		(source, path, filename, sha256, modified_at, processed_at,
		 status, rows_total, rows_imported, rows_duplicate, rows_failed, error)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"traderepublic",
		filePath,
		filepath.Base(filePath),
		sha,
		info.ModTime().Unix(),
		time.Now().Unix(),
		status,
		len(rows),
		newCount,
		dupCount,
		errCount,
		"",
	)
	if err != nil {
		slog.Error("failed to record Trade Republic import", "file", filePath, "err", err)
	}
}

// idxOf validates that the row actually has all required columns present.
// It returns the column-index map for the row, or nil when the row is too
// short or missing a required index.
func idxOf(idx map[string]int, row []string) map[string]int {
	// The required column check above guarantees every required column
	// resolved to a position; verify the row actually has that many columns.
	for col, pos := range idx {
		if pos >= len(row) {
			// A required column could be silently missing; treat the row as
			// malformed rather than reading an empty value.
			_ = col
			return nil
		}
	}
	return idx
}

// normalizeType maps raw CSV type values to normalized transaction types.
func normalizeType(raw string) models.TransactionType {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "BUY", "PURCHASE", "BOUGHT", "ACQUIRE":
		return models.TxTypeBuy
	case "SELL", "SALE", "SOLD":
		return models.TxTypeSell
	case "DEPOSIT", "TRANSFER_INBOUND", "TRANSFER_INSTANT_INBOUND":
		return models.TxTypeDeposit
	case "WITHDRAWAL", "WITHDRAW":
		return models.TxTypeWithdrawal
	case "TRANSFER":
		return models.TxTypeTransfer
	case "FEE":
		return models.TxTypeFee
	case "INTEREST", "INTEREST_PAYMENT":
		return models.TxTypeInterest
	case "DIVIDEND":
		return models.TxTypeDividend
	case "REWARD":
		return models.TxTypeReward
	case "TAX":
		return models.TxTypeTax
	default:
		return models.TxTypeOther
	}
}

// parseOptionalNumeric parses a numeric cell that may legitimately be empty
// (e.g. no fee on a trade, or no shares on a cash row) as zero. Non-empty
// values must parse strictly; an unparseable value is an error.
func parseOptionalNumeric(s string) (decimal.Decimal, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return decimal.Zero, nil
	}
	s, err := normalizeLocalizedNumber(s)
	if err != nil {
		return decimal.Zero, err
	}
	return decimal.NewFromString(s)
}

// normalizeLocalizedNumber rewrites a localized numeric string into the
// canonical decimal-dot form shopspring/decimal accepts: spaces are removed,
// the decimal separator (',' or '.') is replaced with a dot, and every other
// separator is treated as a thousands separator and stripped. Ambiguous or
// malformed input returns an error rather than being parsed as something
// the source did not mean.
func normalizeLocalizedNumber(s string) (string, error) {
	t := strings.NewReplacer(" ", "", "\u00a0", "").Replace(s)
	dots := strings.Count(t, ".")
	commas := strings.Count(t, ",")
	if dots == 0 && commas == 0 {
		return t, nil
	}
	if dots > 0 && commas > 0 {
		// The rightmost separator is the decimal separator; the other
		// (e.g. US "1,234.56" or European "1.234,56") is a thousands
		// separator and is stripped.
		if strings.LastIndex(t, ",") > strings.LastIndex(t, ".") {
			t = strings.ReplaceAll(t, ".", "")
			t = strings.Replace(t, ",", ".", 1)
		} else {
			t = strings.ReplaceAll(t, ",", "")
		}
		return t, nil
	}
	if commas == 0 {
		if dots == 1 {
			return t, nil // plain decimal (e.g. "1500.00")
		}
		// Multiple dots are thousands separators: every group after the
		// first must be exactly three digits.
		parts := strings.Split(t, ".")
		for _, part := range parts[1:] {
			if len(part) != 3 {
				return "", fmt.Errorf("invalid thousands separator: %s", s)
			}
		}
		return strings.Join(parts, ""), nil
	}
	if commas == 1 {
		tail := t[strings.LastIndex(t, ",")+1:]
		if len(tail) <= 2 {
			return strings.Replace(t, ",", ".", 1), nil // decimal comma (e.g. "1500,50")
		}
		if len(tail) == 3 {
			return strings.Replace(t, ",", "", 1), nil // thousands comma (US "1,234")
		}
		return "", fmt.Errorf("invalid decimal separator: %s", s)
	}
	// Multiple commas are thousands separators: every group after the
	// first must be exactly three digits.
	parts := strings.Split(t, ",")
	for _, part := range parts[1:] {
		if len(part) != 3 {
			return "", fmt.Errorf("invalid thousands separator: %s", s)
		}
	}
	return strings.Join(parts, ""), nil
}

// parseDateTime parses a Trade Republic datetime across the formats the CSV
// is known to emit. Returns an error when no format matches.
func parseDateTime(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, fmt.Errorf("empty datetime")
	}
	formats := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02T15:04:05",
		"2006-01-02 15:04:05",
		"2006-01-02",
		"02.01.2006",
		"02.01.2006 15:04:05",
	}
	for _, f := range formats {
		if t, err := time.Parse(f, s); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("unrecognized datetime format")
}
