package coinbase

import (
	"testing"
)

// TestNormalizeLogsMissingTimestamp pins the attribution rule for records
// the normalizers reject because no usable timestamp exists: the rejection
// is counted in errCount, and now also logged loudly with leg and
// external_id so operators can find the dropped record.
func TestNormalizeLogsMissingTimestamp(t *testing.T) {
	h := captureErrLogs(t)

	if _, ok := normalizeLedgerEntry(ledgerEntry{ID: "le-x"}, account{ID: "acc1", Currency: "USD"}); ok {
		t.Error("ledger entry without timestamp must be rejected")
	}
	if _, ok := normalizeTransfer(transferEntry{ID: "tr-x", CreatedAt: "not-a-date"}, account{ID: "acc1", Currency: "USD"}); ok {
		t.Error("transfer with garbage timestamp must be rejected")
	}

	foundLedger, foundTransfer := false, false
	for _, rec := range h.records {
		if rec["leg"] == "ledger" && rec["external_id"] == "le-x" {
			foundLedger = true
		}
		if rec["leg"] == "transfers" && rec["external_id"] == "tr-x" {
			foundTransfer = true
		}
	}
	if !foundLedger {
		t.Errorf("ledger rejection not logged; got %v", h.records)
	}
	if !foundTransfer {
		t.Errorf("transfer rejection not logged; got %v", h.records)
	}
}
