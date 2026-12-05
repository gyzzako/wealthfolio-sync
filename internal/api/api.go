package api

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/example/wealthfolio-sync/internal/database"
)

// Syncer is the contract for triggering a manual synchronization.
type Syncer interface {
	// SyncNow starts a synchronization in the background. It returns false
	// when a synchronization is already in progress.
	SyncNow() bool
}

// NewRouter returns an http.Handler with the service's endpoints.
// db may be nil (tests); status/ready/metrics handlers degrade to 503.
// syncToken protects POST /sync: when non-empty, the request must carry an
// Authorization: Bearer <token> header. Empty leaves /sync unauthenticated.
func NewRouter(db *database.DB, syncer Syncer, syncToken string) http.Handler {
	r := http.NewServeMux()
	r.HandleFunc("/health", healthHandler)
	r.HandleFunc("/ready", readyHandler(db))
	r.HandleFunc("/status", statusHandler(db))
	r.HandleFunc("/metrics", metricsHandler(db))
	r.HandleFunc("/sync", syncHandler(syncer, syncToken))
	return r
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("ok"))
}

func readyHandler(db *database.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if db == nil {
			http.Error(w, "db not configured", http.StatusServiceUnavailable)
			return
		}
		if err := db.Ping(); err != nil {
			http.Error(w, "db not ready", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ready"))
	}
}

type sourceJSON struct {
	Source        string  `json:"source"`
	LastSync      string  `json:"last_sync,omitempty"`
	LastTimestamp string  `json:"last_timestamp,omitempty"`
	LastError     *string `json:"last_error,omitempty"`
}

type runJSON struct {
	Source     string  `json:"source"`
	Status     string  `json:"status"`
	NewCount   int     `json:"new_count"`
	Duplicates int     `json:"duplicates"`
	Errors     int     `json:"errors"`
	StartedAt  string  `json:"started_at"`
	FinishedAt string  `json:"finished_at,omitempty"`
	Error      *string `json:"error,omitempty"`
}

type statusBody struct {
	Time         string       `json:"time"`
	Sources      []sourceJSON `json:"sources"`
	Runs         []runJSON    `json:"runs"`
	Transactions struct {
		Total    int `json:"total"`
		Exported int `json:"exported"`
		Pending  int `json:"pending"`
	} `json:"transactions"`
	Exports struct {
		ByStatus     map[string]int `json:"by_status"`
		LastExportAt string         `json:"last_export_at,omitempty"`
	} `json:"exports"`
	ImportFiles struct {
		Total    int            `json:"total"`
		ByStatus map[string]int `json:"by_status"`
	} `json:"import_files"`
}

func statusHandler(db *database.DB) http.HandlerFunc {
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
			http.Error(w, "status query failed: "+err.Error(), http.StatusServiceUnavailable)
			return
		}

		body := statusBody{
			Time:    time.Now().UTC().Format(time.RFC3339),
			Sources: make([]sourceJSON, 0, len(st.Sources)),
			Runs:    make([]runJSON, 0, len(st.Runs)),
		}
		for _, s := range st.Sources {
			var lastErr *string
			if s.LastError != "" {
				v := s.LastError
				lastErr = &v
			}
			body.Sources = append(body.Sources, sourceJSON{
				Source:        s.Source,
				LastSync:      database.FormatISO(s.LastSync),
				LastTimestamp: database.FormatISO(s.LastTimestamp),
				LastError:     lastErr,
			})
		}
		for _, run := range st.Runs {
			var errMsg *string
			if run.Error != "" {
				v := run.Error
				errMsg = &v
			}
			body.Runs = append(body.Runs, runJSON{
				Source:     run.Source,
				Status:     run.Status,
				NewCount:   run.NewCount,
				Duplicates: run.Duplicates,
				Errors:     run.Errors,
				StartedAt:  database.FormatISO(run.StartedAt),
				FinishedAt: database.FormatISO(run.FinishedAt),
				Error:      errMsg,
			})
		}
		body.Transactions.Total = st.TransactionsTotal
		body.Transactions.Exported = st.TransactionsExported
		body.Transactions.Pending = st.TransactionsTotal - st.TransactionsExported
		body.Exports.ByStatus = st.Exports
		body.Exports.LastExportAt = database.FormatISO(st.LastExportAt)
		body.ImportFiles.Total = st.ImportFileTotal
		body.ImportFiles.ByStatus = st.ImportFiles

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(body)
	}
}

func syncHandler(syncer Syncer, syncToken string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if syncToken != "" && !authorized(r, syncToken) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			w.Write([]byte(`{"error":"unauthorized"}`))
			return
		}
		if !syncer.SyncNow() {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			w.Write([]byte(`{"status":"sync already in progress"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		w.Write([]byte(`{"status":"sync started"}`))
	}
}

// authorized reports whether the request carries the expected bearer token.
// The comparison is constant-time against the full token.
func authorized(r *http.Request, token string) bool {
	header := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if !strings.HasPrefix(header, prefix) {
		return false
	}
	got := strings.TrimPrefix(header, prefix)
	return subtle.ConstantTimeCompare([]byte(got), []byte(token)) == 1
}
