package fsm

import (
	"bytes"
	"io"
	"testing"

	"github.com/ledgerline/ledgerline-raft/pkg/ledgertypes"
)

func sealCmd(dedup, src, ccy string, cycle int64, auth bool) Command {
	return Command{Type: CmdSealCycle, SealCycle: &ledgertypes.SealCycleRequest{
		DedupID: dedup, SourceID: src, Currency: ccy, Cycle: cycle, Authority: auth,
	}}
}

// A seal commits once; replaying the same dedup id returns a duplicate rather
// than re-advancing the frontier or re-emitting.
func TestSealCycle_Idempotent(t *testing.T) {
	f := New("")
	if res := mustApply(t, f, 1, sealCmd("seal-1", "acq", "USD", 5, true)); res.IsError() {
		t.Fatalf("first seal should succeed: %s %s", res.ErrCode, res.ErrMsg)
	}
	dup := mustApply(t, f, 2, sealCmd("seal-1", "acq", "USD", 5, true))
	if dup.IsError() {
		t.Fatalf("replay must not error: %s %s", dup.ErrCode, dup.ErrMsg)
	}
	if dup.Transfer == nil || dup.Transfer.Status != ledgertypes.TransferStatusDuplicate {
		t.Fatalf("replay should report duplicate, got %+v", dup)
	}
}

// The frontier is monotonic per (source, currency): a stale or equal
// authoritative seal is rejected so the clearing watermark never regresses.
func TestSealCycle_MonotonicRejectsStale(t *testing.T) {
	f := New("")
	if res := mustApply(t, f, 1, sealCmd("s-5", "acq", "USD", 5, true)); res.IsError() {
		t.Fatalf("seal 5: %s %s", res.ErrCode, res.ErrMsg)
	}
	if stale := mustApply(t, f, 2, sealCmd("s-3", "acq", "USD", 3, true)); stale.ErrCode != ledgertypes.ErrConflict {
		t.Fatalf("stale authoritative seal must conflict, got %+v", stale)
	}
	if eq := mustApply(t, f, 3, sealCmd("s-5b", "acq", "USD", 5, true)); eq.ErrCode != ledgertypes.ErrConflict {
		t.Fatalf("re-seal same cycle must conflict, got %+v", eq)
	}
	if adv := mustApply(t, f, 4, sealCmd("s-6", "acq", "USD", 6, true)); adv.IsError() {
		t.Fatalf("advancing should succeed: %s %s", adv.ErrCode, adv.ErrMsg)
	}
}

// A provisional seal is recorded/emitted but does NOT advance the authoritative
// frontier, so a later authoritative seal for an earlier cycle is still allowed.
func TestSealCycle_ProvisionalDoesNotAdvanceFrontier(t *testing.T) {
	f := New("")
	if res := mustApply(t, f, 1, sealCmd("p-9", "acq", "USD", 9, false)); res.IsError() {
		t.Fatalf("provisional seal: %s %s", res.ErrCode, res.ErrMsg)
	}
	if res := mustApply(t, f, 2, sealCmd("a-5", "acq", "USD", 5, true)); res.IsError() {
		t.Fatalf("authoritative after provisional should succeed: %s %s", res.ErrCode, res.ErrMsg)
	}
}

func TestSealCycle_Validation(t *testing.T) {
	f := New("")
	if res := mustApply(t, f, 1, sealCmd("", "acq", "USD", 1, true)); res.ErrCode != ledgertypes.ErrInvalidRequest {
		t.Fatalf("missing dedup_id must be invalid_request, got %+v", res)
	}
	if res := mustApply(t, f, 2, sealCmd("x", "", "USD", 1, true)); res.ErrCode != ledgertypes.ErrInvalidRequest {
		t.Fatalf("missing source_id must be invalid_request, got %+v", res)
	}
	if res := mustApply(t, f, 3, sealCmd("y", "acq", "", 1, true)); res.ErrCode != ledgertypes.ErrInvalidRequest {
		t.Fatalf("missing currency must be invalid_request, got %+v", res)
	}
}

// The frontier survives a snapshot/restore round-trip.
func TestSealCycle_SnapshotRestoreKeepsFrontier(t *testing.T) {
	f := New("")
	if res := mustApply(t, f, 1, sealCmd("s-7", "acq", "USD", 7, true)); res.IsError() {
		t.Fatalf("seal 7: %s %s", res.ErrCode, res.ErrMsg)
	}
	snap, err := f.Snapshot()
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	sink := &captureSink{}
	if err := snap.(*fsmSnapshot).Persist(sink); err != nil {
		t.Fatalf("persist: %v", err)
	}
	f2 := New("")
	if err := f2.Restore(io.NopCloser(bytes.NewReader(sink.buf.Bytes()))); err != nil {
		t.Fatalf("restore: %v", err)
	}
	// After restore the frontier is 7, so a stale seal must still conflict.
	if stale := mustApply(t, f2, 2, sealCmd("s-6", "acq", "USD", 6, true)); stale.ErrCode != ledgertypes.ErrConflict {
		t.Fatalf("restored frontier should reject stale seal, got %+v", stale)
	}
	// and advancing still works.
	if adv := mustApply(t, f2, 3, sealCmd("s-8", "acq", "USD", 8, true)); adv.IsError() {
		t.Fatalf("advance after restore should succeed: %s %s", adv.ErrCode, adv.ErrMsg)
	}
}

type captureSink struct{ buf bytes.Buffer }

func (s *captureSink) Write(p []byte) (int, error) { return s.buf.Write(p) }
func (s *captureSink) Close() error                { return nil }
func (s *captureSink) Cancel() error               { return nil }
func (s *captureSink) ID() string                  { return "capture" }

// The settlement cycle stamped on a journal request rides on the emitted
// journal_applied event, so downstream clearing can bucket the capture by the
// cycle it belongs to rather than by arrival time.
func TestJournalAppliedCarriesSettlementCycle(t *testing.T) {
	f := New("")
	createUnlimitedAccount(t, f, 1, "src", "USD")
	createAccount(t, f, 2, "dst", "USD")
	res := mustApply(t, f, 3, Command{
		Type: CmdAssertJournal,
		AssertJournal: &ledgertypes.JournalRequest{
			DedupID:         "j1",
			SettlementCycle: 7,
			Source:          "acq-1",
			Lines: []ledgertypes.JournalLine{
				{AccountID: "src", Direction: ledgertypes.Debit, AmountMinor: 100},
				{AccountID: "dst", Direction: ledgertypes.Credit, AmountMinor: 100},
			},
		},
	})
	if res.IsError() {
		t.Fatalf("journal: %s %s", res.ErrCode, res.ErrMsg)
	}
	_, backlog, cancel := f.Events().Subscribe(0)
	defer cancel()
	found := false
	for _, ev := range backlog {
		if ev.Kind == ledgertypes.EventJournalApplied && ev.DedupID == "j1" {
			found = true
			if ev.Cycle != 7 {
				t.Errorf("journal_applied cycle = %d, want 7", ev.Cycle)
			}
			if ev.Source != "acq-1" {
				t.Errorf("journal_applied source = %q, want acq-1", ev.Source)
			}
		}
	}
	if !found {
		t.Fatal("journal_applied event not found in backlog")
	}
}
