package scheduler

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/example/wealthfolio-sync/internal/config"
	"github.com/example/wealthfolio-sync/internal/connectors"
	"github.com/example/wealthfolio-sync/internal/database"
)

// Exporter is the interface the scheduler needs from a wealthfolio exporter.
type Exporter interface {
	Export(ctx context.Context) error
}

// Scheduler coordinates periodic syncs and manual triggers.
// It keeps a registry of connectors.
type Scheduler struct {
	cfg        *config.Config
	db         *database.DB
	connectors []connectors.Connector
	cron       *cron.Cron
	exporter   Exporter

	ctx context.Context
	// mu guards against overlapping syncs (cron ticks and manual /sync hits).
	mu sync.Mutex
	// inFlight tracks the background sync goroutine so Run can wait for it
	// to finish during shutdown.
	inFlight sync.WaitGroup
}

func New(cfg *config.Config, db *database.DB, connectors []connectors.Connector, exporter Exporter, ctx context.Context) *Scheduler {
	c := cron.New(cron.WithChain(cron.SkipIfStillRunning(cron.DefaultLogger)))
	return &Scheduler{cfg: cfg, db: db, connectors: connectors, cron: c, exporter: exporter, ctx: ctx}
}

// Run starts the cron-driven scheduler and blocks until ctx is cancelled,
// then waits for any in-flight sync to finish.
func (s *Scheduler) Run() {
	spec := "@every " + s.cfg.SyncInterval.String()
	if _, err := s.cron.AddFunc(spec, func() { s.SyncNow() }); err != nil {
		slog.Error("invalid sync interval spec", "spec", spec, "err", err)
		return
	}
	s.cron.Start()
	slog.Info("scheduler started", "interval", s.cfg.SyncInterval)

	<-s.ctx.Done()
	s.cron.Stop()
	// Hold mu across Wait: SyncNow's TryLock then fails during the drain, so
	// no inFlight.Add can run concurrently with Wait (a WaitGroup-contract
	// violation that could let Run return — and main close the DB — while a
	// sync is still starting).
	s.mu.Lock()
	s.inFlight.Wait()
	s.mu.Unlock()
	slog.Info("scheduler stopped")
}

// SyncNow starts a synchronization in the background using the scheduler's
// context. It returns false when a synchronization is already in progress or
// shutdown has begun, so cron ticks and manual /sync triggers can never
// overlap and none can outlive Run's drain.
func (s *Scheduler) SyncNow() bool {
	if s.ctx.Err() != nil {
		// Best-effort: reject new syncs once shutdown has begun so a late
		// /sync cannot outlive Run's drain.
		return false
	}
	if !s.mu.TryLock() {
		return false
	}
	s.inFlight.Add(1)
	go func() {
		defer s.inFlight.Done()
		defer s.mu.Unlock()
		s.syncAll(s.ctx)
	}()
	return true
}

// formatByType renders the per-transaction-type breakdown as a compact
// deterministic string (e.g. "BUY=2 SELL=1"), sorted by type.
func formatByType(byType map[string]int) string {
	if len(byType) == 0 {
		return ""
	}
	keys := make([]string, 0, len(byType))
	for k := range byType {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", k, byType[k]))
	}
	return strings.Join(parts, " ")
}

func (s *Scheduler) syncAll(ctx context.Context) {
	// In dry-run mode nothing is written: no sync runs, no state advances,
	// no Wealthfolio export. Connectors report would-insert / duplicate /
	// error counts through SyncResult; the scheduler logs them.
	dryRun := s.cfg.DryRun
	for _, c := range s.connectors {
		if ctx.Err() != nil {
			return
		}
		slog.Info("sync started", "source", c.Name(), "dry_run", dryRun)
		var runID int64
		if !dryRun {
			var err error
			runID, err = database.CreateSyncRun(s.db, c.Name(), time.Now().UnixMilli())
			if err != nil {
				slog.Error("failed to create sync run", "source", c.Name(), "err", err)
				runID = 0
			}
		}
		state, err := database.GetSyncState(s.db, c.Name())
		if err != nil {
			state = connectors.SyncState{Source: c.Name()}
		}
		res, err := c.Sync(ctx, state)
		finishedAt := time.Now().UnixMilli()
		if err != nil {
			slog.Error("sync failed", "source", c.Name(), "err", err)
			if runID > 0 {
				if ferr := database.FinishSyncRun(s.db, runID, database.SyncRunStatusFailure, 0, 0, 0, err.Error(), finishedAt); ferr != nil {
					slog.Error("failed to finish sync run", "source", c.Name(), "err", ferr)
				}
			}
			if !dryRun {
				state.LastError = err.Error()
				if serr := database.UpsertSyncState(s.db, state); serr != nil {
					slog.Error("failed to persist sync error", "source", c.Name(), "err", serr)
				}
			}
			continue
		}
		slog.Info("sync finished", "source", c.Name(), "new", res.NewCount, "duplicates", res.Duplicates, "errors", res.Errors, "by_type", formatByType(res.ByType), "dry_run", dryRun)
		if runID > 0 {
			if ferr := database.FinishSyncRun(s.db, runID, database.SyncRunStatusSuccess, res.NewCount, res.Duplicates, res.Errors, "", finishedAt); ferr != nil {
				slog.Error("failed to finish sync run", "source", c.Name(), "err", ferr)
			}
		}
	}
	if dryRun {
		slog.Info("dry-run complete", "note", "nothing was imported, exported, or recorded")
		return
	}
	if err := s.exporter.Export(ctx); err != nil {
		slog.Error("exporter error", "err", err)
	}
}
