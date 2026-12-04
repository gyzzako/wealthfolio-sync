package config

import (
	"errors"
	"os"
	"path/filepath"
	"time"
)

// DatabaseFilename is the fixed name of the SQLite database inside the config subdirectory of DataDir.
const DatabaseFilename = "wealthfolio-sync.db"

// Config holds application configuration loaded from environment variables.
// It is intentionally simple; values are parsed lazily.
// All values are strings except for booleans and durations.
// Unknown or missing values fall back to sensible defaults.

type Config struct {
	ListenAddr           string
	DataDir              string
	SyncInterval         time.Duration
	OKXEnabled           bool
	CoinbaseEnabled      bool
	TraderepEnabled      bool
	TraderepImportDir    string
	WealthfolioURL       string
	WealthfolioExportDir string
	WealthfolioAPIToken  string
	DryRun               bool
	InitialLookback      time.Duration
	// SyncAPIToken protects POST /sync with a bearer token. Empty (the
	// default) leaves /sync unauthenticated.
	SyncAPIToken string
}

// Load reads environment variables and returns a Config.
func Load() (*Config, error) {
	cfg := &Config{}

	if addr := os.Getenv("LISTEN_ADDR"); addr != "" {
		cfg.ListenAddr = addr
	} else {
		cfg.ListenAddr = ":8080"
	}

	dataDir := os.Getenv("DATA_DIR")
	if dataDir == "" {
		return nil, errors.New("DATA_DIR not set")
	}
	cfg.DataDir = dataDir

	if si := os.Getenv("SYNC_INTERVAL"); si != "" {
		d, err := time.ParseDuration(si)
		if err != nil {
			return nil, err
		}
		cfg.SyncInterval = d
	} else {
		cfg.SyncInterval = 10 * time.Minute
	}

	cfg.OKXEnabled = os.Getenv("OKX_ENABLED") == "true"
	cfg.CoinbaseEnabled = os.Getenv("COINBASE_ENABLED") == "true"
	cfg.TraderepEnabled = os.Getenv("TRADE_REPUBLIC_ENABLED") == "true"

	if dir := os.Getenv("TRADE_REPUBLIC_IMPORT_DIR"); dir != "" {
		cfg.TraderepImportDir = dir
	} else {
		cfg.TraderepImportDir = filepath.Join(cfg.DataDir, "import", "traderepublic")
	}

	cfg.WealthfolioURL = os.Getenv("WEALTHFOLIO_URL")
	cfg.WealthfolioAPIToken = os.Getenv("WEALTHFOLIO_API_TOKEN")
	if dir := os.Getenv("WEALTHFOLIO_EXPORT_DIR"); dir != "" {
		cfg.WealthfolioExportDir = dir
	} else {
		cfg.WealthfolioExportDir = filepath.Join(cfg.DataDir, "wealthfolio-exports")
	}

	cfg.DryRun = os.Getenv("DRY_RUN") == "true"
	cfg.SyncAPIToken = os.Getenv("SYNC_API_TOKEN")

	if il := os.Getenv("INITIAL_LOOKBACK"); il != "" {
		d, err := time.ParseDuration(il)
		if err != nil {
			return nil, err
		}
		cfg.InitialLookback = d
	} else {
		cfg.InitialLookback = 30 * 24 * time.Hour
	}

	return cfg, nil
}

// DatabasePath returns the path to the SQLite database inside DataDir/config.
func (c *Config) DatabasePath() string {
	return filepath.Join(c.DataDir, "config", DatabaseFilename)
}
