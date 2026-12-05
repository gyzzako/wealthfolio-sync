package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/example/wealthfolio-sync/internal/api"
	"github.com/example/wealthfolio-sync/internal/config"
	"github.com/example/wealthfolio-sync/internal/connectors"
	"github.com/example/wealthfolio-sync/internal/connectors/coinbase"
	"github.com/example/wealthfolio-sync/internal/connectors/okx"
	"github.com/example/wealthfolio-sync/internal/connectors/traderepublic"
	"github.com/example/wealthfolio-sync/internal/database"
	wealthfolioExporter "github.com/example/wealthfolio-sync/internal/exporters/wealthfolio"
	"github.com/example/wealthfolio-sync/internal/scheduler"
)

// Conservative HTTP timeouts: every handler is fast JSON (health/ready/
// status; /sync returns 202 immediately), so these cost nothing and bound
// slow-client and hung-response abuse. The shutdown grace in main is 10s.
const (
	readHeaderTimeout = 5 * time.Second
	readTimeout       = 15 * time.Second
	writeTimeout      = 30 * time.Second
	idleTimeout       = 90 * time.Second
)

// newHTTPServer builds the API server with the standard timeouts applied.
func newHTTPServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
	}
}

func main() {
	var (
		// Optional override; when unset, the effective address comes from
		// LISTEN_ADDR (default :8080) via config.
		listenAddrFlag = flag.String("listen", "", "address to listen on (overrides LISTEN_ADDR)")
	)
	flag.Parse()

	// Load config
	cfg, err := config.Load()
	if err != nil {
		slog.Error("failed to load config", "err", err)
		os.Exit(1)
	}

	// Effective listen address: explicit -listen flag wins over LISTEN_ADDR.
	addr := cfg.ListenAddr
	if *listenAddrFlag != "" {
		addr = *listenAddrFlag
	}

	// Init database
	db, err := database.Open(cfg.DatabasePath())
	if err != nil {
		slog.Error("failed to open database", "err", err)
		os.Exit(1)
	}

	// Run migrations
	if err := database.Migrate(db); err != nil {
		slog.Error("failed to run migrations", "err", err)
		os.Exit(1)
	}

	// Create connectors based on config
	var connSlice []connectors.Connector
	if cfg.OKXEnabled {
		connSlice = append(connSlice, okx.New(db, cfg.InitialLookback, cfg.DryRun))
	}
	if cfg.CoinbaseEnabled {
		connSlice = append(connSlice, coinbase.New(db, cfg.InitialLookback, cfg.DryRun))
	}
	if cfg.TraderepEnabled {
		connSlice = append(connSlice, traderepublic.New(db, cfg.DryRun))
	}

	// SIGINT/SIGTERM cancel the context: the scheduler stops, in-flight syncs
	// abort through context cancellation, and the server shuts down cleanly.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	exporter := wealthfolioExporter.New(db, cfg)
	sched := scheduler.New(cfg, db, connSlice, exporter, ctx)

	// Run the initial synchronization (spec §20). It starts in the
	// background and never blocks startup: the HTTP server is available
	// immediately and /sync remains the manual trigger. Skipping is fine:
	// a cron tick or an earlier sync may already be running.
	if sched.SyncNow() {
		slog.Info("initial sync started")
	}

	schedDone := make(chan struct{})
	go func() {
		defer close(schedDone)
		sched.Run()
	}()

	// Start HTTP server
	srv := newHTTPServer(addr, api.NewRouter(db, sched, cfg.SyncAPIToken))
	serverErr := make(chan error, 1)
	go func() {
		slog.Info("starting server", "addr", addr)
		serverErr <- srv.ListenAndServe()
	}()

	exitCode := 0
	select {
	case <-ctx.Done():
		slog.Info("shutdown requested")
	case err := <-serverErr:
		if err != nil && err != http.ErrServerClosed {
			slog.Error("server error", "err", err)
			exitCode = 1
		}
	}

	// Stop accepting new requests and drain in-flight ones.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		slog.Error("http shutdown error", "err", err)
	}

	// Wait for the scheduler to finish (its in-flight sync aborts via ctx).
	select {
	case <-schedDone:
	case <-time.After(10 * time.Second):
		slog.Warn("scheduler did not stop within timeout")
	}

	if err := db.Close(); err != nil {
		slog.Error("database close error", "err", err)
	}
	os.Exit(exitCode)
}
