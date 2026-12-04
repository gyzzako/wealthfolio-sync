package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadRequiresDataDir(t *testing.T) {
	old := os.Getenv("DATA_DIR")
	os.Unsetenv("DATA_DIR")
	defer func() { os.Setenv("DATA_DIR", old) }()

	_, err := Load()
	if err == nil {
		t.Error("expected error when DATA_DIR missing")
	}
}

func TestLoadDerivesPathsFromDataDir(t *testing.T) {
	dir := t.TempDir()
	for _, k := range []string{"TRADE_REPUBLIC_IMPORT_DIR", "WEALTHFOLIO_EXPORT_DIR"} {
		os.Unsetenv(k)
	}
	old := os.Getenv("DATA_DIR")
	os.Setenv("DATA_DIR", dir)
	defer func() { os.Setenv("DATA_DIR", old) }()

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.DataDir != dir {
		t.Errorf("DataDir = %q, want %q", cfg.DataDir, dir)
	}
	if want := filepath.Join(dir, "config", DatabaseFilename); cfg.DatabasePath() != want {
		t.Errorf("DatabasePath() = %q, want %q", cfg.DatabasePath(), want)
	}
	if want := filepath.Join(dir, "import", "traderepublic"); cfg.TraderepImportDir != want {
		t.Errorf("TraderepImportDir = %q, want %q", cfg.TraderepImportDir, want)
	}
	if want := filepath.Join(dir, "wealthfolio-exports"); cfg.WealthfolioExportDir != want {
		t.Errorf("WealthfolioExportDir = %q, want %q", cfg.WealthfolioExportDir, want)
	}
}
