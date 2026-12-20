package clearing

import (
	"context"
	"testing"

	"github.com/ledgerline/ledgerline-clearing/internal/engineclient"
	"github.com/ledgerline/ledgerline-clearing/internal/stream"
)

func journalDedups(eng *stubEngine) []string {
	out := make([]string, 0, len(eng.journals))
	for _, j := range eng.journals {
		out = append(out, j.DedupID)
	}
	return out
}

func hasDedup(eng *stubEngine, want string) bool {
	for _, j := range eng.journals {
		if j.DedupID == want {
			return true
		}
	}
	return false
}

func newPayableStub() *stubEngine {
	eng := newStubEngine()
	eng.accounts["merchant-payable"] = &engineclient.Account{AccountID: "merchant-payable", Currency: "USD"}
	return eng
}

// A cycle must not close until an authoritative seal proves it complete.
func TestCloseReady_WaitsForAuthoritativeSeal(t *testing.T) {
	eng := newPayableStub()
	svc := NewService(eng)
	svc.Ingest(Capture{MerchantID: "m1", Currency: "USD", NetMinor: 9700, Ref: "a", Cycle: 1, SourceID: "s1"})

	if _, err := svc.CloseReadyCycles(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if len(eng.journals) != 0 {
		t.Fatalf("must not close before seal, journals=%v", journalDedups(eng))
	}

	svc.IngestSeal(Seal{SourceID: "s1", Currency: "USD", Cycle: 1, Kind: SealAuthoritative})
	batches, err := svc.CloseReadyCycles(context.Background())
	if err != nil {
		t.Fatalf("close: %v", err)
	}
	if len(batches) != 1 || !hasDedup(eng, "clr-USD-1") {
		t.Fatalf("expected clr-USD-1 after seal, batches=%+v journals=%v", batches, journalDedups(eng))
	}
}

// The watermark is min over contributing sources: a lagging source holds the
// whole cycle open so it is never under-batched.
func TestMinOverSources_LaggingSourceBlocks(t *testing.T) {
	eng := newPayableStub()
	svc := NewService(eng)
	svc.Ingest(Capture{MerchantID: "m1", Currency: "USD", NetMinor: 100, Ref: "a", Cycle: 1, SourceID: "s1"})
	svc.Ingest(Capture{MerchantID: "m1", Currency: "USD", NetMinor: 200, Ref: "b", Cycle: 1, SourceID: "s2"})

	svc.IngestSeal(Seal{SourceID: "s1", Currency: "USD", Cycle: 1, Kind: SealAuthoritative})
	if wm := svc.Watermarks()["USD"]; wm != -1 {
		t.Fatalf("expected blocked watermark -1, got %d", wm)
	}
	if _, err := svc.CloseReadyCycles(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if len(eng.journals) != 0 {
		t.Fatalf("must not close while s2 unsealed, journals=%v", journalDedups(eng))
	}

	svc.IngestSeal(Seal{SourceID: "s2", Currency: "USD", Cycle: 1, Kind: SealAuthoritative})
	if _, err := svc.CloseReadyCycles(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if !hasDedup(eng, "clr-USD-1") {
		t.Fatalf("expected clr-USD-1 once both sealed, journals=%v", journalDedups(eng))
	}
	ok, problems := svc.Audit()
	if !ok {
		t.Fatalf("audit failed: %v", problems)
	}
}

// A late item never reopens a closed batch; it posts an append-only adjustment.
func TestLateRoutedToAdjustment(t *testing.T) {
	eng := newPayableStub()
	svc := NewService(eng)
	svc.Ingest(Capture{MerchantID: "m1", Currency: "USD", NetMinor: 1000, Ref: "a", Cycle: 1, SourceID: "s1"})
	svc.IngestSeal(Seal{SourceID: "s1", Currency: "USD", Cycle: 1, Kind: SealAuthoritative})
	if _, err := svc.CloseReadyCycles(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if !hasDedup(eng, "clr-USD-1") {
		t.Fatalf("final batch missing, journals=%v", journalDedups(eng))
	}

	// late capture belonging to the already-closed cycle 1
	svc.Ingest(Capture{MerchantID: "m1", Currency: "USD", NetMinor: -300, Ref: "late", Cycle: 1, SourceID: "s1"})
	if _, err := svc.CloseReadyCycles(context.Background()); err != nil {
		t.Fatalf("flush late: %v", err)
	}
	if !hasDedup(eng, "clr-USD-1-adjust") {
		t.Fatalf("expected append-only adjustment journal, journals=%v", journalDedups(eng))
	}
	// the original final batch is untouched (exactly one clr-USD-1, no reopen)
	if _, err := svc.CloseReadyCycles(context.Background()); err != nil {
		t.Fatalf("second close: %v", err)
	}
	ok, problems := svc.Audit()
	if !ok {
		t.Fatalf("audit failed after late: %v", problems)
	}
}

// Replaying the same captures + seals must not post a batch twice.
func TestReplayIdempotent(t *testing.T) {
	eng := newPayableStub()
	svc := NewService(eng)
	for i := 0; i < 2; i++ {
		svc.Ingest(Capture{MerchantID: "m1", Currency: "USD", NetMinor: 500, Ref: "a", Cycle: 1, SourceID: "s1"})
		svc.Ingest(Capture{MerchantID: "m1", Currency: "USD", NetMinor: 500, Ref: "b", Cycle: 1, SourceID: "s1"})
		svc.IngestSeal(Seal{SourceID: "s1", Currency: "USD", Cycle: 1, Kind: SealAuthoritative})
	}
	if _, err := svc.CloseReadyCycles(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if _, err := svc.CloseReadyCycles(context.Background()); err != nil {
		t.Fatalf("second close: %v", err)
	}
	if len(eng.journals) != 1 {
		t.Fatalf("replay must post the batch once, journals=%v", journalDedups(eng))
	}
	if got := eng.journals[0].Lines[0].AmountMinor; got != 1000 {
		t.Errorf("net = %d, want 1000 (dedup by Ref)", got)
	}
	ok, problems := svc.Audit()
	if !ok {
		t.Fatalf("audit failed: %v", problems)
	}
}

// Seals advance monotonically; a seal for an older cycle is ignored.
func TestSealMonotonic(t *testing.T) {
	eng := newPayableStub()
	svc := NewService(eng)
	svc.Ingest(Capture{MerchantID: "m1", Currency: "USD", NetMinor: 100, Ref: "a", Cycle: 1, SourceID: "s1"})
	svc.Ingest(Capture{MerchantID: "m1", Currency: "USD", NetMinor: 100, Ref: "b", Cycle: 2, SourceID: "s1"})
	svc.IngestSeal(Seal{SourceID: "s1", Currency: "USD", Cycle: 1, Kind: SealAuthoritative})
	svc.IngestSeal(Seal{SourceID: "s1", Currency: "USD", Cycle: 0, Kind: SealAuthoritative}) // regression ignored
	if _, err := svc.CloseReadyCycles(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if hasDedup(eng, "clr-USD-2") {
		t.Fatalf("cycle 2 must stay open (frontier still 1), journals=%v", journalDedups(eng))
	}
	svc.IngestSeal(Seal{SourceID: "s1", Currency: "USD", Cycle: 2, Kind: SealAuthoritative})
	if _, err := svc.CloseReadyCycles(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if !hasDedup(eng, "clr-USD-2") {
		t.Fatalf("expected clr-USD-2 after frontier advanced, journals=%v", journalDedups(eng))
	}
}

// Grace keeps a bucket open until the frontier passes cycle+Grace, absorbing
// stragglers into the same batch instead of a late adjustment.
func TestGraceDelaysClose(t *testing.T) {
	eng := newPayableStub()
	svc := NewService(eng)
	svc.Grace = 1
	svc.Ingest(Capture{MerchantID: "m1", Currency: "USD", NetMinor: 100, Ref: "a", Cycle: 1, SourceID: "s1"})
	svc.IngestSeal(Seal{SourceID: "s1", Currency: "USD", Cycle: 1, Kind: SealAuthoritative}) // 1 >= 1+1 false
	if _, err := svc.CloseReadyCycles(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if len(eng.journals) != 0 {
		t.Fatalf("grace should hold cycle open, journals=%v", journalDedups(eng))
	}
	svc.IngestSeal(Seal{SourceID: "s1", Currency: "USD", Cycle: 2, Kind: SealAuthoritative}) // 2 >= 1+1 true
	if _, err := svc.CloseReadyCycles(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if !hasDedup(eng, "clr-USD-1") {
		t.Fatalf("expected clr-USD-1 once grace passed, journals=%v", journalDedups(eng))
	}
}

// Provisional seals never finalise a settlement-of-record batch.
func TestProvisionalDoesNotClose(t *testing.T) {
	eng := newPayableStub()
	svc := NewService(eng)
	svc.Ingest(Capture{MerchantID: "m1", Currency: "USD", NetMinor: 100, Ref: "a", Cycle: 1, SourceID: "s1"})
	svc.IngestSeal(Seal{SourceID: "s1", Currency: "USD", Cycle: 5, Kind: SealProvisional})
	if _, err := svc.CloseReadyCycles(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if len(eng.journals) != 0 {
		t.Fatalf("provisional must not close a cycle, journals=%v", journalDedups(eng))
	}
	svc.IngestSeal(Seal{SourceID: "s1", Currency: "USD", Cycle: 1, Kind: SealAuthoritative})
	if _, err := svc.CloseReadyCycles(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if !hasDedup(eng, "clr-USD-1") {
		t.Fatalf("authoritative seal should close, journals=%v", journalDedups(eng))
	}
}

// RunClearing force-closes regardless of the watermark (legacy/admin path).
func TestRunClearingForceIgnoresWatermark(t *testing.T) {
	eng := newPayableStub()
	svc := NewService(eng)
	svc.Ingest(Capture{MerchantID: "m1", Currency: "USD", NetMinor: 100, Ref: "a", Cycle: 1, SourceID: "s1"})
	b, err := svc.RunClearing(context.Background())
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if !hasDedup(eng, "clr-USD-1") {
		t.Fatalf("force run should post clr-USD-1, journals=%v", journalDedups(eng))
	}
	if b.Count != 1 {
		t.Errorf("aggregate count = %d, want 1", b.Count)
	}
}

// End-to-end over the ledger event contract: a journal_applied event carrying a
// settlement cycle is bucketed by that cycle; a cycle_sealed control event
// advances the watermark; only then does CloseReadyCycles post the batch. A
// capture that arrives for the already-closed cycle posts an append-only
// adjustment, never reopening the batch.
func TestStreamDriven_CycleSealClosesAndLateAdjusts(t *testing.T) {
	eng := newPayableStub()
	svc := NewService(eng)

	// acquiring journals a capture for cycle 1 (credit leg to merchant-payable).
	svc.HandleEvent(stream.Event{
		Kind: "journal_applied", DedupID: "cap-1", Currency: "USD", Cycle: 1,
		Lines: []stream.Line{
			{AccountID: "scheme-receivable", Direction: "debit", AmountMinor: 10000, Currency: "USD"},
			{AccountID: "merchant-payable", Direction: "credit", AmountMinor: 9700, Currency: "USD", CostCenter: "m1"},
			{AccountID: "acquiring-fee-revenue", Direction: "credit", AmountMinor: 300, Currency: "USD"},
		},
	})
	// cycle not sealed yet -> must not close.
	if _, err := svc.CloseReadyCycles(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if len(eng.journals) != 0 {
		t.Fatalf("must not close cycle 1 before its seal, journals=%v", journalDedups(eng))
	}

	// acquiring declares cycle 1 complete (default source, matching the capture).
	svc.HandleEvent(stream.Event{Kind: "cycle_sealed", Currency: "USD", Cycle: 1, Authority: true})
	if _, err := svc.CloseReadyCycles(context.Background()); err != nil {
		t.Fatalf("close after seal: %v", err)
	}
	if !hasDedup(eng, "clr-USD-1") {
		t.Fatalf("expected clr-USD-1 after seal, journals=%v", journalDedups(eng))
	}

	// a capture for the now-closed cycle 1 arrives late -> append-only adjust.
	svc.HandleEvent(stream.Event{
		Kind: "journal_applied", DedupID: "cap-1-late", Currency: "USD", Cycle: 1,
		Lines: []stream.Line{
			{AccountID: "merchant-payable", Direction: "credit", AmountMinor: 500, Currency: "USD", CostCenter: "m1"},
		},
	})
	if _, err := svc.CloseReadyCycles(context.Background()); err != nil {
		t.Fatalf("flush late: %v", err)
	}
	if !hasDedup(eng, "clr-USD-1-adjust") {
		t.Fatalf("expected append-only clr-USD-1-adjust, journals=%v", journalDedups(eng))
	}
	if ok, problems := svc.Audit(); !ok {
		t.Fatalf("audit failed: %v", problems)
	}
}

// CapturesFromEvent attributes a capture to the event's settlement cycle.
func TestCapturesFromEvent_CarriesCycle(t *testing.T) {
	ev := stream.Event{
		Kind: "journal_applied", DedupID: "cap-9", Currency: "USD", Cycle: 42,
		Lines: []stream.Line{
			{AccountID: "merchant-payable", Direction: "credit", AmountMinor: 100, Currency: "USD", CostCenter: "m1"},
		},
	}
	got := CapturesFromEvent(ev, "merchant-payable")
	if len(got) != 1 || got[0].Cycle != 42 {
		t.Fatalf("capture should carry cycle 42, got %+v", got)
	}
}

// Multi-source over the event stream: captures from two acquiring shards land in
// the same cycle; the cycle stays open until BOTH sources seal it (min over
// contributing sources), so a lagging shard is never under-batched.
func TestStreamDriven_MultiSourceMinWatermark(t *testing.T) {
	eng := newPayableStub()
	svc := NewService(eng)

	capFrom := func(src, ref string, amt int64) stream.Event {
		return stream.Event{
			Kind: "journal_applied", DedupID: ref, Currency: "USD", Cycle: 1, Source: src,
			Lines: []stream.Line{
				{AccountID: "merchant-payable", Direction: "credit", AmountMinor: amt, Currency: "USD", CostCenter: "m1"},
			},
		}
	}
	svc.HandleEvent(capFrom("acq-1", "c1", 1000))
	svc.HandleEvent(capFrom("acq-2", "c2", 2000))

	// only acq-1 seals -> watermark is min(acq-1=1, acq-2=missing) = blocked.
	svc.HandleEvent(stream.Event{Kind: "cycle_sealed", Currency: "USD", Cycle: 1, Source: "acq-1", Authority: true})
	if wm := svc.Watermarks()["USD"]; wm != -1 {
		t.Fatalf("expected blocked watermark -1 while acq-2 unsealed, got %d", wm)
	}
	if _, err := svc.CloseReadyCycles(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if len(eng.journals) != 0 {
		t.Fatalf("must not close until all sources seal, journals=%v", journalDedups(eng))
	}

	// acq-2 seals too -> min frontier = 1 >= cycle 1 -> closeable.
	svc.HandleEvent(stream.Event{Kind: "cycle_sealed", Currency: "USD", Cycle: 1, Source: "acq-2", Authority: true})
	if _, err := svc.CloseReadyCycles(context.Background()); err != nil {
		t.Fatalf("close after both seal: %v", err)
	}
	if !hasDedup(eng, "clr-USD-1") {
		t.Fatalf("expected clr-USD-1 once both sources sealed, journals=%v", journalDedups(eng))
	}
	if got := eng.journals[0].Lines[0].AmountMinor; got != 3000 {
		t.Errorf("net = %d, want 3000 (both sources' captures)", got)
	}
	if ok, problems := svc.Audit(); !ok {
		t.Fatalf("audit failed: %v", problems)
	}
}
