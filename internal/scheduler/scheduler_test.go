package scheduler

import (
	"context"
	"errors"
	"testing"

	"github.com/example/wealthfolio-sync/internal/config"
	"github.com/example/wealthfolio-sync/internal/connectors"
	"github.com/example/wealthfolio-sync/internal/database"
	wealthfolioExporter "github.com/example/wealthfolio-sync/internal/exporters/wealthfolio"
)

type blockingConnector struct {
	entered chan struct{}
	release chan struct{}
}

func (c *blockingConnector) Name() string { return "stub" }

func (c *blockingConnector) Sync(_ context.Context, _ connectors.SyncState) (connectors.SyncResult, error) {
	c.entered <- struct{}{}
	<-c.release
	return connectors.SyncResult{}, nil
}

type failingConnector struct{}

func (c *failingConnector) Name() string { return "failing" }

func (c *failingConnector) Sync(_ context.Context, _ connectors.SyncState) (connectors.SyncResult, error) {
	return connectors.SyncResult{}, errors.New("boom")
}

func openTestDB(t *testing.T) *database.DB {
	t.Helper()
	db, err := database.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := database.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func TestSyncNowGuardsOverlap(t *testing.T) {
	db := openTestDB(t)
	cfg := &config.Config{}
	stub := &blockingConnector{
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sched := New(cfg, db, []connectors.Connector{stub}, wealthfolioExporter.New(db, cfg), ctx)

	if !sched.SyncNow() {
		t.Fatal("expected the first SyncNow to start")
	}
	<-stub.entered
	if sched.SyncNow() {
		t.Error("expected false while a sync is in progress")
	}
	close(stub.release)
	sched.inFlight.Wait()
	if !sched.SyncNow() {
		t.Error("expected SyncNow to start again after the first sync finished")
	}
	sched.inFlight.Wait()
}

func TestSyncErrorIsPersisted(t *testing.T) {
	db := openTestDB(t)
	cfg := &config.Config{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sched := New(cfg, db, []connectors.Connector{&failingConnector{}}, wealthfolioExporter.New(db, cfg), ctx)

	// SyncNow starts a background goroutine; wait for it to finish.
	if !sched.SyncNow() {
		t.Fatal("expected SyncNow to start")
	}
	sched.inFlight.Wait()

	state, err := database.GetSyncState(db, "failing")
	if err != nil {
		t.Fatalf("get sync state: %v", err)
	}
	if state.LastError != "boom" {
		t.Fatalf("expected last_error %q, got %q", "boom", state.LastError)
	}
}

type stubConnector struct {
	name string
	res  connectors.SyncResult
}

func (c *stubConnector) Name() string { return c.name }

func (c *stubConnector) Sync(_ context.Context, _ connectors.SyncState) (connectors.SyncResult, error) {
	return c.res, nil
}

type fakeExporter struct {
	calls int
}

func (f *fakeExporter) Export(_ context.Context) error {
	f.calls++
	return nil
}

type syncRunRow struct {
	source     string
	status     string
	newCount   int
	finishedAt int64
	errStr     string
}

func querySyncRuns(t *testing.T, db *database.DB) []syncRunRow {
	t.Helper()
	rows, err := db.Query(`SELECT source, status, new_count, finished_at, COALESCE(error, '') FROM sync_runs ORDER BY id`)
	if err != nil {
		t.Fatalf("query sync_runs: %v", err)
	}
	defer rows.Close()
	var out []syncRunRow
	for rows.Next() {
		var r syncRunRow
		if err := rows.Scan(&r.source, &r.status, &r.newCount, &r.finishedAt, &r.errStr); err != nil {
			t.Fatalf("scan sync_runs: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate sync_runs: %v", err)
	}
	return out
}

func TestSyncRunRecordedOnSuccess(t *testing.T) {
	db := openTestDB(t)
	cfg := &config.Config{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sched := New(cfg, db, []connectors.Connector{
		&stubConnector{name: "stub-a", res: connectors.SyncResult{NewCount: 2}},
		&stubConnector{name: "stub-b", res: connectors.SyncResult{NewCount: 2}},
	}, &fakeExporter{}, ctx)

	if !sched.SyncNow() {
		t.Fatal("expected SyncNow to start")
	}
	sched.inFlight.Wait()

	rows := querySyncRuns(t, db)
	if len(rows) != 2 {
		t.Fatalf("expected 2 sync_runs rows, got %d", len(rows))
	}
	bySource := map[string]syncRunRow{}
	for _, r := range rows {
		bySource[r.source] = r
	}
	for _, src := range []string{"stub-a", "stub-b"} {
		r, ok := bySource[src]
		if !ok {
			t.Errorf("missing sync_runs row for %s", src)
			continue
		}
		if r.status != database.SyncRunStatusSuccess {
			t.Errorf("%s: expected status %q, got %q", src, database.SyncRunStatusSuccess, r.status)
		}
		if r.newCount != 2 {
			t.Errorf("%s: expected new_count 2, got %d", src, r.newCount)
		}
		if r.finishedAt == 0 {
			t.Errorf("%s: expected finished_at to be set", src)
		}
	}
}

func TestSyncRunRecordedOnFatal(t *testing.T) {
	db := openTestDB(t)
	cfg := &config.Config{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sched := New(cfg, db, []connectors.Connector{&failingConnector{}}, &fakeExporter{}, ctx)

	if !sched.SyncNow() {
		t.Fatal("expected SyncNow to start")
	}
	sched.inFlight.Wait()

	rows := querySyncRuns(t, db)
	if len(rows) != 1 {
		t.Fatalf("expected 1 sync_runs row, got %d", len(rows))
	}
	r := rows[0]
	if r.source != "failing" {
		t.Errorf("expected source %q, got %q", "failing", r.source)
	}
	if r.status != database.SyncRunStatusFailure {
		t.Errorf("expected status %q, got %q", database.SyncRunStatusFailure, r.status)
	}
	if r.errStr != "boom" {
		t.Errorf("expected error %q, got %q", "boom", r.errStr)
	}
}

func TestExportCalledOncePerCycle(t *testing.T) {
	db := openTestDB(t)
	cfg := &config.Config{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fe := &fakeExporter{}
	sched := New(cfg, db, []connectors.Connector{
		&stubConnector{name: "stub-a", res: connectors.SyncResult{NewCount: 1}},
		&stubConnector{name: "stub-b", res: connectors.SyncResult{NewCount: 1}},
	}, fe, ctx)

	if !sched.SyncNow() {
		t.Fatal("expected SyncNow to start")
	}
	sched.inFlight.Wait()

	if fe.calls != 1 {
		t.Fatalf("expected Export called exactly once, got %d", fe.calls)
	}
}

func TestFailingConnectorDoesNotBlockExport(t *testing.T) {
	db := openTestDB(t)
	cfg := &config.Config{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fe := &fakeExporter{}
	sched := New(cfg, db, []connectors.Connector{
		&failingConnector{},
		&stubConnector{name: "stub-b", res: connectors.SyncResult{NewCount: 3}},
	}, fe, ctx)

	if !sched.SyncNow() {
		t.Fatal("expected SyncNow to start")
	}
	sched.inFlight.Wait()

	if fe.calls != 1 {
		t.Fatalf("expected Export called once despite connector failure, got %d", fe.calls)
	}
	rows := querySyncRuns(t, db)
	if len(rows) != 2 {
		t.Fatalf("expected 2 sync_runs rows, got %d", len(rows))
	}
	bySource := map[string]syncRunRow{}
	for _, r := range rows {
		bySource[r.source] = r
	}
	failing, ok := bySource["failing"]
	if !ok {
		t.Fatal("missing sync_runs row for failing connector")
	}
	if failing.status != database.SyncRunStatusFailure {
		t.Errorf("failing: expected status %q, got %q", database.SyncRunStatusFailure, failing.status)
	}
	if failing.errStr != "boom" {
		t.Errorf("failing: expected error %q, got %q", "boom", failing.errStr)
	}
	stub, ok := bySource["stub-b"]
	if !ok {
		t.Fatal("missing sync_runs row for stub connector")
	}
	if stub.status != database.SyncRunStatusSuccess {
		t.Errorf("stub-b: expected status %q, got %q", database.SyncRunStatusSuccess, stub.status)
	}
	if stub.newCount != 3 {
		t.Errorf("stub-b: expected new_count 3, got %d", stub.newCount)
	}
}

func TestDryRunWritesNothing(t *testing.T) {
	db := openTestDB(t)
	cfg := &config.Config{DryRun: true}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fe := &fakeExporter{}
	sched := New(cfg, db, []connectors.Connector{
		&stubConnector{name: "stub-a", res: connectors.SyncResult{NewCount: 3}},
	}, fe, ctx)

	if !sched.SyncNow() {
		t.Fatal("expected SyncNow to start")
	}
	sched.inFlight.Wait()

	if fe.calls != 0 {
		t.Fatalf("expected exporter skipped in dry-run, called %d times", fe.calls)
	}
	if rows := querySyncRuns(t, db); len(rows) != 0 {
		t.Fatalf("expected no sync_runs rows in dry-run, got %d", len(rows))
	}
	if state, err := database.GetSyncState(db, "stub-a"); err == nil && state.Source != "" {
		t.Fatalf("expected no sync state persisted in dry-run, got %+v", state)
	}
}

func TestDryRunFailureDoesNotPersistError(t *testing.T) {
	db := openTestDB(t)
	cfg := &config.Config{DryRun: true}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fe := &fakeExporter{}
	sched := New(cfg, db, []connectors.Connector{&failingConnector{}}, fe, ctx)

	if !sched.SyncNow() {
		t.Fatal("expected SyncNow to start")
	}
	sched.inFlight.Wait()

	if fe.calls != 0 {
		t.Fatalf("expected exporter skipped in dry-run, called %d times", fe.calls)
	}
	if rows := querySyncRuns(t, db); len(rows) != 0 {
		t.Fatalf("expected no sync_runs rows in dry-run, got %d", len(rows))
	}
	if state, err := database.GetSyncState(db, "failing"); err == nil && state.LastError != "" {
		t.Fatalf("expected no sync error persisted in dry-run, got %+v", state)
	}
}

func TestFormatByType(t *testing.T) {
	if got := formatByType(nil); got != "" {
		t.Errorf("expected empty string for nil map, got %q", got)
	}
	if got := formatByType(map[string]int{}); got != "" {
		t.Errorf("expected empty string for empty map, got %q", got)
	}
	got := formatByType(map[string]int{"SELL": 8, "BUY": 12, "FEE": 5})
	if got != "BUY=12 FEE=5 SELL=8" {
		t.Errorf("expected sorted BUY=12 FEE=5 SELL=8, got %q", got)
	}
}
