package api

import (
	"fmt"
	"net/http"
	"sort"
	"strings"

	"github.com/example/wealthfolio-sync/internal/database"
)

// metricsContentType is the Prometheus text exposition media type.
const metricsContentType = "text/plain; version=0.0.4; charset=utf-8"

// metricsHandler serves GET /metrics in the Prometheus text exposition
// format, derived from the same status snapshot GET /status uses.
func metricsHandler(db *database.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if db == nil {
			http.Error(w, "db not configured", http.StatusServiceUnavailable)
			return
		}
		st, err := database.GetStatus(db)
		if err != nil {
			http.Error(w, "metrics query failed: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", metricsContentType)
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(renderMetrics(st)))
	}
}

// renderMetrics renders the Prometheus text exposition for a status snapshot.
// Output order is deterministic: sources in the source-sorted order GetStatus
// returns, map-backed families in sorted-label order.
func renderMetrics(st *database.Status) string {
	var b strings.Builder

	// Per-source last-record timestamp from sync state.
	familyHeader(&b, "wf_sync_last_timestamp_ms", "gauge", "Epoch ms of the newest source record seen, per source; 0 when none.")
	for _, s := range st.Sources {
		writeLabeledSample(&b, "wf_sync_last_timestamp_ms", "source", s.Source, s.LastTimestamp)
	}

	// Most recent sync run per source: duration and success.
	familyHeader(&b, "wf_sync_last_run_duration_ms", "gauge", "Duration in ms of the most recent sync run per source; 0 while a run is still in progress.")
	for _, run := range st.Runs {
		dur := int64(0)
		if run.FinishedAt > run.StartedAt {
			dur = run.FinishedAt - run.StartedAt
		}
		writeLabeledSample(&b, "wf_sync_last_run_duration_ms", "source", run.Source, dur)
	}
	familyHeader(&b, "wf_sync_last_run_success", "gauge", "1 when the most recent sync run finished with SUCCESS, else 0.")
	for _, run := range st.Runs {
		success := int64(0)
		if run.Status == database.SyncRunStatusSuccess {
			success = 1
		}
		writeLabeledSample(&b, "wf_sync_last_run_success", "source", run.Source, success)
	}

	// Transaction counts.
	familyHeader(&b, "wf_transactions", "gauge", "Current number of transaction rows in the database.")
	writeSample(&b, "wf_transactions", int64(st.TransactionsTotal))
	familyHeader(&b, "wf_transactions_exported", "gauge", "Current number of transaction rows marked exported.")
	writeSample(&b, "wf_transactions_exported", int64(st.TransactionsExported))

	// Export rows per status.
	familyHeader(&b, "wf_exports", "gauge", "Export rows per status.")
	for _, status := range sortedStatuses(st.Exports) {
		writeLabeledSample(&b, "wf_exports", "status", status, int64(st.Exports[status]))
	}

	// Latest successful export time.
	familyHeader(&b, "wf_last_export_timestamp_ms", "gauge", "Epoch ms of the latest successful export; 0 when none.")
	writeSample(&b, "wf_last_export_timestamp_ms", st.LastExportAt)

	// Trade Republic import-file records per status.
	familyHeader(&b, "wf_import_files", "gauge", "Trade Republic import-file records per status.")
	for _, status := range sortedStatuses(st.ImportFiles) {
		writeLabeledSample(&b, "wf_import_files", "status", status, int64(st.ImportFiles[status]))
	}

	return b.String()
}

func familyHeader(b *strings.Builder, name, typ, help string) {
	fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, typ)
}

func writeSample(b *strings.Builder, name string, value int64) {
	fmt.Fprintf(b, "%s %d\n", name, value)
}

func writeLabeledSample(b *strings.Builder, name, label, labelValue string, value int64) {
	fmt.Fprintf(b, "%s{%s=\"%s\"} %d\n", name, label, escapeLabelValue(labelValue), value)
}

// escapeLabelValue escapes a label value per the Prometheus text format:
// backslash, double quote and newline.
func escapeLabelValue(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	return strings.ReplaceAll(s, "\n", `\n`)
}

func sortedStatuses(m map[string]int) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
