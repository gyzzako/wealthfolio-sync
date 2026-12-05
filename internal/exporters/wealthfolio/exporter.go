package wealthfolio

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/gyzzako/wealthfolio-sync/internal/config"
	"github.com/gyzzako/wealthfolio-sync/internal/database"
	"github.com/gyzzako/wealthfolio-sync/internal/models"
)

// Exporter writes normalized transactions to CSV files in the configured
// export directory, one CSV per source (e.g. okx, coinbase, traderepublic). Each
// CSV follows Wealthfolio's documented import format:
//
// Wealthfolio does not currently publish a documented REST import API for
// self-hosted instances, so CSV import is the supported automation mechanism.
// Files must be UTF-8 encoded with ISO-8601 dates and decimal points.

type Exporter struct {
	db  *database.DB
	cfg *config.Config
}

func New(db *database.DB, cfg *config.Config) *Exporter {
	return &Exporter{db: db, cfg: cfg}
}

// activityType maps our normalized types to Wealthfolio activity types.
var activityTypeMap = map[models.TransactionType]string{
	models.TxTypeBuy:        "BUY",
	models.TxTypeSell:       "SELL",
	models.TxTypeDeposit:    "DEPOSIT",
	models.TxTypeWithdrawal: "WITHDRAWAL",
	models.TxTypeTransfer:   "TRANSFER_IN",
	models.TxTypeFee:        "FEE",
	models.TxTypeInterest:   "INTEREST",
	models.TxTypeDividend:   "DIVIDEND",
	models.TxTypeTax:        "TAX",
	models.TxTypeOther:      "OTHER",
	models.TxTypeReward:     "DIVIDEND",
}

func (e *Exporter) Export(ctx context.Context) error {
	// A cancelled context must not start any export work.
	if err := ctx.Err(); err != nil {
		return err
	}
	now := time.Now().UnixMilli()

	if err := database.ResetStaleExporting(e.db, database.DestinationWealthfolioCSV); err != nil {
		return fmt.Errorf("reset stale exports: %w", err)
	}

	txns, skipped, err := database.GetUnexportedTransactions(e.db)
	if err != nil {
		return fmt.Errorf("fetch unexported transactions: %w", err)
	}

	// Corrupt rows are surfaced, not silently zeroed: each skip is logged,
	// its export row marked FAILED (visible via /status), and a summary
	// error joined into the result. Clean rows still export.
	var skipErr error
	if len(skipped) > 0 {
		skipErr = e.recordSkipped(skipped, now)
	}

	if len(txns) == 0 {
		slog.Info("no unexported transactions - nothing to export")
		return skipErr
	}

	// Group by source so each source lands in its own CSV, written and
	// tracked independently: one failing source must not abort the others.
	bySource := map[string][]models.Transaction{}
	for _, t := range txns {
		bySource[t.Source] = append(bySource[t.Source], t)
	}
	sources := make([]string, 0, len(bySource))
	for source := range bySource {
		sources = append(sources, source)
	}
	sort.Strings(sources)

	var errs []error
	for _, source := range sources {
		// Stop between sources on cancellation: remaining sources are not
		// touched at all.
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		if err := e.exportSource(ctx, source, bySource[source], now); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(append([]error{skipErr}, errs...)...)
}

// recordSkipped surfaces transactions excluded for unparseable decimal
// fields: each is logged in full, and a FAILED export row records the reason
// so the /status endpoint exposes it. The transactions keep exported_at NULL
// so they are retried after manual repair. The returned summary error is
// joined into Export's result.
func (e *Exporter) recordSkipped(skipped []database.SkippedTransaction, now int64) error {
	order := make([]int64, 0, len(skipped))
	reasons := map[int64]string{}
	seen := map[int64]bool{}
	for _, s := range skipped {
		slog.Error("skipping transaction with unparseable decimal field",
			"transaction_id", s.ID, "field", s.Field, "value", s.Value, "error", s.Err)
		if !seen[s.ID] {
			seen[s.ID] = true
			order = append(order, s.ID)
		}
		part := fmt.Sprintf("%s=%q: %v", s.Field, s.Value, s.Err)
		if reasons[s.ID] == "" {
			reasons[s.ID] = part
		} else {
			reasons[s.ID] += "; " + part
		}
	}
	if _, err := database.CreateExportRows(e.db, order, database.DestinationWealthfolioCSV, now); err != nil {
		slog.Error("failed to create export rows for skipped transactions", "error", err)
	}
	for _, id := range order {
		if err := database.FailExport(e.db, []int64{id}, reasons[id], now); err != nil {
			slog.Error("failed to mark skipped transaction failed", "transaction_id", id, "error", err)
		}
	}
	return fmt.Errorf("%d transaction(s) skipped: unparseable decimal fields (details in logs and /status)", len(order))
}

// exportSource exports one source's transactions: writes one CSV file named
// wealthfolio_import_<source>_<unix>.csv, records per-transaction export rows,
// and marks the transactions exported on success. Failures mark this source's
// rows FAILED and are returned as an error; other sources are unaffected. A
// cancelled context aborts the write: the partial CSV is removed and the rows
// are marked FAILED through the same failure path.
func (e *Exporter) exportSource(ctx context.Context, source string, txns []models.Transaction, now int64) error {
	txnIDs := make([]int64, 0, len(txns))
	for _, t := range txns {
		txnIDs = append(txnIDs, t.ID)
	}

	if _, err := database.CreateExportRows(e.db, txnIDs, database.DestinationWealthfolioCSV, now); err != nil {
		return fmt.Errorf("source %s: create export rows: %w", source, err)
	}

	if err := database.MarkExporting(e.db, txnIDs, now); err != nil {
		return fmt.Errorf("source %s: mark exporting: %w", source, err)
	}

	fileName, err := e.writeCSV(ctx, source, txns)
	if err != nil {
		if fileName != "" {
			removePartialFile(filepath.Join(e.cfg.WealthfolioExportDir, fileName))
		}
		if failErr := database.FailExport(e.db, txnIDs, err.Error(), now); failErr != nil {
			slog.Error("failed to mark exports failed", "error", failErr)
		}
		return fmt.Errorf("source %s: write wealthfolio csv: %w", source, err)
	}

	filePath := filepath.Join(e.cfg.WealthfolioExportDir, fileName)
	if info, statErr := os.Stat(filePath); statErr != nil || info.Size() == 0 {
		reason := "csv file is empty"
		if statErr != nil {
			reason = statErr.Error()
		}
		removePartialFile(filePath)
		if failErr := database.FailExport(e.db, txnIDs, reason, now); failErr != nil {
			slog.Error("failed to mark exports failed", "error", failErr)
		}
		return fmt.Errorf("source %s: write wealthfolio csv: %s", source, reason)
	}

	if err := database.CompleteExport(ctx, e.db, txnIDs, fileName, now); err != nil {
		if fileName != "" {
			removePartialFile(filepath.Join(e.cfg.WealthfolioExportDir, fileName))
		}
		if failErr := database.FailExport(e.db, txnIDs, err.Error(), now); failErr != nil {
			slog.Error("failed to mark exports failed", "error", failErr)
		}
		return fmt.Errorf("source %s: mark exports complete: %w", source, err)
	}

	slog.Info("wealthfolio csv export", "source", source, "file", fileName, "transactions", len(txns))
	return nil
}

func removePartialFile(path string) {
	if err := os.Remove(path); err != nil {
		slog.Error("failed to delete partial csv", "path", path, "error", err)
	}
}

func (e *Exporter) writeCSV(ctx context.Context, source string, txns []models.Transaction) (name string, err error) {
	if e.cfg.WealthfolioExportDir == "" {
		return "", fmt.Errorf("WealthfolioExportDir is not configured")
	}
	if err := ensureDir(e.cfg.WealthfolioExportDir); err != nil {
		return "", err
	}

	name = fmt.Sprintf("wealthfolio_import_%s_%d.csv", source, time.Now().Unix())
	path := filepath.Join(e.cfg.WealthfolioExportDir, name)
	f, err := createFile(path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	w := csv.NewWriter(f)
	w.UseCRLF = false
	defer func() {
		w.Flush()
		if cerr := w.Error(); err == nil {
			err = cerr
		}
	}()

	header := []string{
		"date", "symbol", "instrumentType", "quantity", "activityType",
		"unitPrice", "currency", "fee", "tax", "amount", "fxRate", "subtype", "comment",
	}
	if err := w.Write(header); err != nil {
		return name, err
	}

	for _, t := range txns {
		if err := ctx.Err(); err != nil {
			return name, err
		}
		activity, ok := activityTypeMap[t.Type]
		if !ok {
			activity = "OTHER"
		}
		instrumentType := ""
		if t.Asset != "" {
			instrumentType = "EQUITY"
		}

		// Wealthfolio documents DEPOSIT and WITHDRAWAL amounts as positive
		// magnitudes ("Cash: Increases by amount" / "Cash: Decreases by amount").
		amount := t.Amount
		if t.Type == models.TxTypeDeposit || t.Type == models.TxTypeWithdrawal {
			amount = amount.Abs()
		}

		comment := fmt.Sprintf("imported:%s:%s:%s", t.Source, t.Account, t.ExternalID)
		if d := strings.TrimSpace(t.Metadata["description"]); d != "" {
			comment = d
		}
		row := []string{
			formatDate(t.Timestamp),
			t.Asset,
			instrumentType,
			t.Quantity.String(),
			activity,
			t.Price.String(),
			t.QuoteCurrency,
			t.Fee.String(),
			"",
			amount.String(),
			"",
			"",
			comment,
		}
		if err := w.Write(row); err != nil {
			return name, err
		}
	}
	return name, nil
}

func formatDate(ts int64) string {
	if ts <= 0 {
		return ""
	}
	return time.UnixMilli(ts).UTC().Format("2006-01-02")
}

func ensureDir(path string) error {
	return os.MkdirAll(path, 0o755)
}

// createFile is a package-level variable so tests can inject file-creation
// failures (e.g. to exercise per-source failure isolation).
var createFile = func(path string) (*os.File, error) {
	return os.Create(path)
}
