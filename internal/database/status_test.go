package database

import "testing"

// TestGetStatusLatestRunPerSource covers the "latest sync_runs row per
// source" query with several sources and two runs for one source: the
// highest-id run per source must be the one returned, for every source.
func TestGetStatusLatestRunPerSource(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	now := int64(1000)

	// Two runs for okx: the second (higher id) must win.
	first, err := CreateSyncRun(db, "okx", now)
	if err != nil {
		t.Fatalf("create first okx run: %v", err)
	}
	if err := FinishSyncRun(db, first, SyncRunStatusFailure, 1, 0, 1, "old", now+1); err != nil {
		t.Fatalf("finish first okx run: %v", err)
	}
	second, err := CreateSyncRun(db, "okx", now+10)
	if err != nil {
		t.Fatalf("create second okx run: %v", err)
	}
	if err := FinishSyncRun(db, second, SyncRunStatusSuccess, 3, 1, 0, "", now+15); err != nil {
		t.Fatalf("finish second okx run: %v", err)
	}
	// coinbase: RUNNING, inserted last.
	if _, err := CreateSyncRun(db, "coinbase", now+20); err != nil {
		t.Fatalf("create coinbase run: %v", err)
	}

	st, err := GetStatus(db)
	if err != nil {
		t.Fatalf("get status: %v", err)
	}
	if len(st.Runs) != 2 {
		t.Fatalf("expected 2 latest runs, got %d: %+v", len(st.Runs), st.Runs)
	}
	// Source-sorted: coinbase first, then okx.
	if st.Runs[0].Source != "coinbase" || st.Runs[0].Status != SyncRunStatusRunning {
		t.Errorf("expected coinbase RUNNING first, got %+v", st.Runs[0])
	}
	okx := st.Runs[1]
	if okx.Source != "okx" {
		t.Fatalf("expected okx second, got %+v", okx)
	}
	if okx.Status != SyncRunStatusSuccess {
		t.Errorf("expected latest okx run SUCCESS, got %q", okx.Status)
	}
	if okx.StartedAt != now+10 || okx.FinishedAt != now+15 {
		t.Errorf("expected okx latest run timings %d/%d, got %d/%d", now+10, now+15, okx.StartedAt, okx.FinishedAt)
	}
	if okx.NewCount != 3 || okx.Duplicates != 1 {
		t.Errorf("expected counts 3/1, got %d/%d", okx.NewCount, okx.Duplicates)
	}
}
