// Command okx-archive-import imports one quarter of OKX's quarterly
// bills-history archive (spot trades) into the local Wealthfolio database.
// It is a one-off importer, not part of the regular scheduled sync.
//
// It looks for OKX credentials in the environment (or a .env file in the
// working directory). It never prints credential values.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/gyzzako/wealthfolio-sync/internal/config"
	"github.com/gyzzako/wealthfolio-sync/internal/connectors/okx"
	"github.com/gyzzako/wealthfolio-sync/internal/database"
	wealthfolioExporter "github.com/gyzzako/wealthfolio-sync/internal/exporters/wealthfolio"
)

const usage = `Usage: okx-archive-import [options]

Options:
  -year string       archive year, 4 digits (default: 2026)
  -quarter string    archive quarter, Q1-Q4 (default: Q3 — pick a past quarter)
  -db string         SQLite database path (overrides DATA_DIR)
  -dry-run           fetch/parse/count only; do not insert or export
  -include-others    also insert non-trade bills (fees, deposits, withdrawals,
                     transfers). NOT recommended: rows already in the database
                     were imported from the regular bills endpoint and use the
                     same billId, so re-importing may double-insert.

  -no-export         do not run the Wealthfolio export after inserting
  -skip-apply        skip the POST apply step and go straight to GET (the file
                     already exists) — saves apply quota (12/day)
  -keep-file string   write the decompressed CSV to this path for inspection
  -export-dir string directory for the export CSV (default: <DATA_DIR>/wealthfolio-exports)

Default inserts (applied by default, no flags needed):
  - spot fills (subTypes 1/2/204/205) as BUY/SELL trades
  - conversions (subTypes 320/321): paired legs are merged into one BUY/SELL
    trade of the received asset (e.g. BUY 11.02 SOL for 999.99 EUR)

Environment:
  OKX_API_KEY, OKX_API_SECRET, OKX_API_PASSPHRASE (from .env or the environment)
  DATA_DIR                                        (unless -db is given)
`

func main() {
	flag.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	year := flag.String("year", "2026", "archive year, 4 digits")
	quarter := flag.String("quarter", "Q3", "archive quarter, Q1-Q4")
	dbPath := flag.String("db", "", "SQLite database path (overrides DATA_DIR)")
	dryRun := flag.Bool("dry-run", false, "fetch/parse/count only; do not insert or export")
	includeOthers := flag.Bool("include-others", false, "also insert non-trade bills (not recommended)")
	skipApply := flag.Bool("skip-apply", false, "skip the POST apply step; the archive file already exists")
	keepFile := flag.String("keep-file", "", "write the decompressed CSV to this path for inspection")
	noExport := flag.Bool("no-export", false, "do not run the Wealthfolio export after inserting")
	exportDir := flag.String("export-dir", "", "directory for the export CSV (default: <DATA_DIR>/wealthfolio-exports)")
	flag.Parse()

	// The repository's config never reads .env on its own; the importer loads
	// it here so credentials can live in an untracked .env file. Values in the
	// environment always win; the file is never printed.
	if loaded, found := loadDotEnv(".env"); found {
		slog.Info("loaded .env", "keys_loaded", loaded)
	}

	dbPathFlag := *dbPath
	if dbPathFlag == "" {
		dataDir := os.Getenv("DATA_DIR")
		if dataDir != "" {
			dbPathFlag = filepath.Join(dataDir, "config", config.DatabaseFilename)
		}
	}
	if dbPathFlag == "" && !*dryRun {
		failure("no database path: pass -db or set DATA_DIR (in the environment or .env)")
	}

	opts := okx.ImportOptions{
		IncludeOthers: *includeOthers,
		SkipApply:     *skipApply,
		KeepFile:      *keepFile,
		DryRun:        *dryRun,
	}
	err := run(*year, *quarter, dbPathFlag, opts, *dryRun, *noExport, *exportDir)

	if err != nil {
		slog.Error("okx archive import failed", "err", err)
		os.Exit(1)
	}
}

func run(year, quarter, dbPath string, opts okx.ImportOptions, dryRun, noExport bool, exportDir string) error {
	// Fail fast on the common case: no credentials. ImportQuarter also
	// verifies this, but the remediation is clearer to print up front.
	for _, k := range []string{"OKX_API_KEY", "OKX_API_SECRET", "OKX_API_PASSPHRASE"} {
		if os.Getenv(k) == "" {
			return fmt.Errorf("missing credential %s — set it in the environment or in a .env file (never commit it)", k)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Hour)
	defer cancel()

	dir := exportDir
	if dir == "" {
		dir = os.Getenv("WEALTHFOLIO_EXPORT_DIR")
	}
	if dir == "" {
		if dataDir := os.Getenv("DATA_DIR"); dataDir != "" {
			dir = filepath.Join(dataDir, "wealthfolio-exports")
		} else {
			dir = "./wealthfolio-exports"
		}
	}

	var db *database.DB
	var err error
	if !dryRun {
		db, err = database.Open(dbPath)
		if err != nil {
			return fmt.Errorf("open database: %w", err)
		}
		defer db.Close()
		if err := database.Migrate(db); err != nil {
			return fmt.Errorf("migrate database: %w", err)
		}
	}

	conn := okx.New(db, 0, false)
	res, err := conn.ImportQuarter(ctx, year, quarter, opts)
	if err != nil {
		return err
	}

	if dryRun {
		slog.Info("dry-run summary (nothing was inserted)",
			"year", res.Year, "quarter", res.Quarter,
			"file_bytes", res.FileBytes,
			"rows", res.Rows, "trades", res.TradeRows, "non_trades", res.NonTradeRows,
			"would_insert", res.Inserted,
			"skipped", res.Skipped, "failed", res.Failed, "kept_file", res.KeptFile)
		return nil
	}

	slog.Info("import complete",
		"year", res.Year, "quarter", res.Quarter,
		"file_bytes", res.FileBytes,
		"rows", res.Rows, "trades", res.TradeRows, "non_trades", res.NonTradeRows,
		"inserted", res.Inserted, "duplicates", res.Duplicates,
		"skipped", res.Skipped, "failed", res.Failed, "kept_file", res.KeptFile)

	// Export is last and idempotent: it writes one CSV for all unexported
	// transactions (all sources) and records per-transaction export rows.
	if noExport {
		slog.Info("export skipped (-no-export)")
		return nil
	}
	cfg := &config.Config{WealthfolioExportDir: dir}
	exporter := wealthfolioExporter.New(db, cfg)
	if err := exporter.Export(ctx); err != nil {
		return fmt.Errorf("wealthfolio export failed (the import itself is complete; re-run with no -no-export flag or only the export afterwards): %w", err)
	}
	slog.Info("export complete", "dir", dir)
	return nil
}

func failure(msg string) {
	slog.Error(msg)
	os.Exit(1)
}

// loadDotEnv reads a KEY=VALUE .env file and sets any unset keys in the
// environment. Already-set environment variables always win. Blank lines and
// lines starting with '#' are ignored. Surrounding quotes are stripped.
func loadDotEnv(path string) (int, bool) {
	data, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return 0, false
	}
	loaded := 0
	for _, raw := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		if len(value) >= 2 {
			if (strings.HasPrefix(value, `"`) && strings.HasSuffix(value, `"`)) ||
				(strings.HasPrefix(value, `'`) && strings.HasSuffix(value, `'`)) {
				value = value[1 : len(value)-1]
			}
		}
		if key == "" {
			continue
		}
		if os.Getenv(key) == "" {
			// best effort; a missing file or permission error must not crash the importer
			_ = os.Setenv(key, value)
			loaded++
		}
	}
	return loaded, true
}
