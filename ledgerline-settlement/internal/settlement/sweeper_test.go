package settlement

import (
	"context"
	"testing"
	"time"

	"github.com/ledgerline/ledgerline-settlement/internal/engineclient"
)

func newTestSweeper(o *Orchestrator, staleAfter time.Duration) *Sweeper {
	return &Sweeper{Orch: o, StaleAfter: staleAfter}
}

// TestSweep_RecoversLostRailCallback is the core recovery: the rail decided
// while the driver was down, so nobody applied the outcome. The ledger still
// knows the settlement is in flight and still holds its rail reference, which
// is enough for the patrol to fetch the verdict and apply it.
func TestSweep_RecoversLostRailCallback(t *testing.T) {
	o, eng, r := newTestOrch()
	fundUser(eng, "user", 1000)
	ctx := context.Background()

	stl, err := o.CreateWithdrawal(ctx, "sw1", "user", 300, "USD")
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	r.decide(stl.RailRef, "settled", "")

	rep := newTestSweeper(o, 0).SweepOnce(ctx)
	if len(rep.Recovered) != 1 || rep.Recovered[0] != stl.SettlementID {
		t.Fatalf("expected the in-flight settlement recovered, got %+v (errors %v)", rep, rep.Errors)
	}
	if got := eng.settlements[stl.SettlementID].Status; got != "posted" {
		t.Errorf("status = %s, want posted", got)
	}
	// Withdrawal was optimistically posted at submission, so settling moves
	// nothing — and the recovery must not move it twice.
	if eng.accounts["user"].BalanceMinor != 700 {
		t.Errorf("user balance = %d, want 700", eng.accounts["user"].BalanceMinor)
	}
}

// TestSweep_ResubmitsUnderSameRailRef covers the crash between mark-processing
// and Submit: the ledger says in-flight, the rail has never heard of it. The
// patrol re-sends under the SAME reference, which is only possible because the
// reference was made durable first.
func TestSweep_ResubmitsUnderSameRailRef(t *testing.T) {
	o, eng, r := newTestOrch()
	fundUser(eng, "user", 1000)
	ctx := context.Background()

	stl, err := o.CreateWithdrawal(ctx, "sw2", "user", 300, "USD")
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if r.submitCount(stl.RailRef) != 1 {
		t.Fatalf("expected exactly one submit before the crash, got %d", r.submitCount(stl.RailRef))
	}
	r.forget(stl.RailRef)

	rep := newTestSweeper(o, 0).SweepOnce(ctx)
	if len(rep.Resubmitted) != 1 || rep.Resubmitted[0] != stl.SettlementID {
		t.Fatalf("expected a resubmission, got %+v (errors %v)", rep, rep.Errors)
	}
	if n := r.submitCount(stl.RailRef); n != 2 {
		t.Errorf("resubmit must reuse rail_ref %q: submit count = %d, want 2", stl.RailRef, n)
	}
	if st, _, _ := r.Query(stl.RailRef); st != RailInFlight {
		t.Errorf("rail state after resubmit = %s, want in_flight", st)
	}
	// Re-sending must not debit the customer a second time.
	if eng.accounts["user"].BalanceMinor != 700 {
		t.Errorf("user balance = %d, want 700", eng.accounts["user"].BalanceMinor)
	}
}

// TestSweep_DrivesPendingSettlement covers the crash between create and
// mark-processing: the intent is durable but the rail was never called.
func TestSweep_DrivesPendingSettlement(t *testing.T) {
	o, eng, r := newTestOrch()
	fundUser(eng, "user", 1000)
	ctx := context.Background()
	if err := o.ensureFunding(ctx, "USD"); err != nil {
		t.Fatalf("ensure funding: %v", err)
	}

	// Bypass the driver's own create path to leave the settlement pending.
	stl, err := eng.CreateSettlement(ctx, engineclient.CreateSettlementRequest{
		DedupID: "sw3", Kind: engineclient.SettlementWithdrawal, AccountID: "user",
		FundingAccount: "bank-clearing", AmountMinor: 300, Currency: "USD", TimeoutSeconds: 3600,
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if stl.Status != "pending" {
		t.Fatalf("setup: status = %s, want pending", stl.Status)
	}

	rep := newTestSweeper(o, 0).SweepOnce(ctx)
	if len(rep.Driven) != 1 || rep.Driven[0] != stl.SettlementID {
		t.Fatalf("expected the pending settlement driven, got %+v (errors %v)", rep, rep.Errors)
	}
	wantRef := RailRefFor(stl.SettlementID)
	if got := eng.settlements[stl.SettlementID]; got.Status != "processing" || got.RailRef != wantRef {
		t.Errorf("after sweep: status=%s rail_ref=%q, want processing/%s", got.Status, got.RailRef, wantRef)
	}
	if r.submitCount(wantRef) != 1 {
		t.Errorf("rail submits for %q = %d, want 1", wantRef, r.submitCount(wantRef))
	}
}

// TestSweep_FlagsStaleWithoutResolving pins the deliberate choice NOT to
// auto-fail a settlement that has been in flight too long: the money may still
// move, so staleness is an escalation signal, not a verdict.
func TestSweep_FlagsStaleWithoutResolving(t *testing.T) {
	o, eng, r := newTestOrch()
	fundUser(eng, "user", 1000)
	ctx := context.Background()

	stl, err := o.CreateWithdrawal(ctx, "sw4", "user", 300, "USD")
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	eng.settlements[stl.SettlementID].SubmittedAt = time.Now().UTC().Add(-72 * time.Hour)

	rep := newTestSweeper(o, 24*time.Hour).SweepOnce(ctx)
	if len(rep.Stale) != 1 || rep.Stale[0] != stl.SettlementID {
		t.Fatalf("expected a stale report, got %+v", rep)
	}
	if got := eng.settlements[stl.SettlementID].Status; got != "processing" {
		t.Errorf("stale settlement must stay processing, got %s", got)
	}
	if eng.accounts["user"].BalanceMinor != 700 {
		t.Errorf("stale reporting must not move balances: %d", eng.accounts["user"].BalanceMinor)
	}
	if len(r.submitted) != 1 {
		t.Errorf("an in-flight instruction must not be resubmitted: %v", r.submitted)
	}
}

func TestSweep_IgnoresTerminalSettlements(t *testing.T) {
	o, eng, _ := newTestOrch()
	fundUser(eng, "user", 1000)
	ctx := context.Background()

	stl, _ := o.CreateWithdrawal(ctx, "sw5", "user", 300, "USD")
	if err := o.OnRailResult(ctx, stl.SettlementID, "settled", ""); err != nil {
		t.Fatalf("settle: %v", err)
	}
	rep := newTestSweeper(o, time.Hour).SweepOnce(ctx)
	if rep.Scanned != 0 || rep.ActionsTaken() != 0 {
		t.Errorf("terminal settlements must not be patrolled: %+v", rep)
	}
}

// TestSweep_SafeToRunRepeatedly asserts the patrol converges: a second run over
// the same state takes no further action and moves no further money, which is
// what lets several driver instances sweep concurrently.
func TestSweep_SafeToRunRepeatedly(t *testing.T) {
	o, eng, r := newTestOrch()
	fundUser(eng, "user", 1000)
	ctx := context.Background()

	stl, _ := o.CreateWithdrawal(ctx, "sw6", "user", 300, "USD")
	r.decide(stl.RailRef, "failed", "ACH R01")
	s := newTestSweeper(o, 0)

	first := s.SweepOnce(ctx)
	if len(first.Recovered) != 1 {
		t.Fatalf("first sweep: %+v", first)
	}
	balance := eng.accounts["user"].BalanceMinor

	second := s.SweepOnce(ctx)
	if second.Scanned != 0 || second.ActionsTaken() != 0 {
		t.Errorf("second sweep must be a no-op: %+v", second)
	}
	if eng.accounts["user"].BalanceMinor != balance {
		t.Errorf("repeated sweeps moved money: %d -> %d", balance, eng.accounts["user"].BalanceMinor)
	}
}

// orderCheckingRail fails a test if Submit ever runs before the ledger recorded
// the reference — the invariant that makes crash recovery possible.
type orderCheckingRail struct {
	*stubRail
	eng      *stubEngine
	violated bool
}

func (r *orderCheckingRail) Submit(ref, id string, amount int64) {
	if !r.eng.hasCall("MarkProcessing:" + id) {
		r.violated = true
	}
	r.stubRail.Submit(ref, id, amount)
}

func TestDriver_RailRefIsDurableBeforeSubmit(t *testing.T) {
	eng := newStubEngine()
	r := &orderCheckingRail{stubRail: newStubRail(), eng: eng}
	o := NewOrchestrator(eng, r)
	fundUser(eng, "user", 1000)
	ctx := context.Background()

	stl, err := o.CreateWithdrawal(ctx, "ord1", "user", 300, "USD")
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if r.violated {
		t.Error("Submit reached the rail before mark-processing committed the rail_ref")
	}
	if want := RailRefFor(stl.SettlementID); stl.RailRef != want {
		t.Errorf("rail_ref = %q, want %q", stl.RailRef, want)
	}
	if stl.SubmittedAt.IsZero() {
		t.Error("submitted_at must be stamped at mark-processing")
	}
	if len(r.submitted) != 1 || r.submitted[0] != stl.RailRef {
		t.Errorf("rail submissions = %v, want [%s]", r.submitted, stl.RailRef)
	}
}
