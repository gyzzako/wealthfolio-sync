package connectors

import "context"

// SyncState holds state for a connector.
type SyncState struct {
	Source        string
	LastSync      int64
	LastTimestamp int64
	Cursor        string
	// LastError is the error from the last failed sync for this source,
	// cleared on the next successful sync.
	LastError string
}

// SyncResult represents outcome of a sync run.
// ByType counts newly imported (or, in dry-run mode, would-be-imported)
// transactions per transaction type (e.g. "BUY", "SELL", "FEE").
type SyncResult struct {
	NewCount   int
	Duplicates int
	Errors     int
	ByType     map[string]int
}

// Connector defines behavior for a data source.
type Connector interface {
	Name() string
	Sync(ctx context.Context, state SyncState) (SyncResult, error)
}
