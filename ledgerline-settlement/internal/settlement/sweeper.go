package settlement

import (
	"context"
	"log"
	"time"

	"github.com/ledgerline/ledgerline-settlement/internal/engineclient"
)

// SweepReport records what one patrol did. Every non-zero field is a recovery:
// a non-empty report means the driver and the rail had drifted apart and the
// ledger was the only thing that could reconcile them.
type SweepReport struct {
	Scanned int `json:"scanned"`
	// Driven: pending settlements that were never submitted (crash between
	// create and mark-processing).
	Driven []string `json:"driven,omitempty"`
	// Resubmitted: processing settlements whose reference the rail had never
	// received (crash between mark-processing and Submit).
	Resubmitted []string `json:"resubmitted,omitempty"`
	// Recovered: the rail had already decided but the callback was lost.
	Recovered []string `json:"recovered,omitempty"`
	// Stale: still in flight past StaleAfter. Reported, never auto-resolved.
	Stale  []string `json:"stale,omitempty"`
	Errors []string `json:"errors,omitempty"`
}

// ActionsTaken reports whether the patrol did anything beyond scanning.
func (r SweepReport) ActionsTaken() int {
	return len(r.Driven) + len(r.Resubmitted) + len(r.Recovered) + len(r.Stale) + len(r.Errors)
}

// Sweeper patrols in-flight settlements. It answers "the driver crashed — who
// pushes the in-flight instructions now?" by re-deriving the work queue from
// the ledger instead of remembering it locally.
//
// Unlike the FSM's expiry sweep, this uses the wall clock: it only issues
// idempotent commands and never writes replicated state, so a non-deterministic
// read of time cannot diverge anything. For the same reason several instances
// may sweep concurrently — every action is keyed by DedupID on the engine and
// by rail reference on the rail, so overlapping patrols collapse into one.
type Sweeper struct {
	Orch       *Orchestrator
	Interval   time.Duration
	StaleAfter time.Duration
	Logger     *log.Logger
}

// Run patrols on a ticker until ctx is cancelled. A zero Interval disables it.
func (s *Sweeper) Run(ctx context.Context) {
	if s.Interval <= 0 {
		return
	}
	t := time.NewTicker(s.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			rep := s.SweepOnce(ctx)
			if n := rep.ActionsTaken(); n > 0 && s.Logger != nil {
				s.Logger.Printf("sweep: scanned=%d driven=%d resubmitted=%d recovered=%d stale=%d errors=%d",
					rep.Scanned, len(rep.Driven), len(rep.Resubmitted), len(rep.Recovered), len(rep.Stale), len(rep.Errors))
			}
		}
	}
}

// SweepOnce patrols every in-flight settlement once.
func (s *Sweeper) SweepOnce(ctx context.Context) SweepReport {
	var rep SweepReport
	inFlight, err := s.Orch.Engine.ListInFlightSettlements(ctx)
	if err != nil {
		rep.Errors = append(rep.Errors, "list in-flight: "+err.Error())
		return rep
	}
	now := time.Now().UTC()
	for i := range inFlight {
		stl := &inFlight[i]
		rep.Scanned++
		switch stl.Status {
		case "pending":
			if _, err := s.Orch.drivePending(ctx, stl); err != nil {
				rep.Errors = append(rep.Errors, stl.SettlementID+": "+err.Error())
				continue
			}
			rep.Driven = append(rep.Driven, stl.SettlementID)
		case "processing":
			s.sweepProcessing(ctx, stl, now, &rep)
		}
	}
	return rep
}

func (s *Sweeper) sweepProcessing(ctx context.Context, stl *engineclient.Settlement, now time.Time, rep *SweepReport) {
	if stl.RailRef == "" {
		rep.Errors = append(rep.Errors, stl.SettlementID+": processing without a rail reference")
		return
	}
	state, outcome, reason := s.Orch.Rail.Query(stl.RailRef)
	switch state {
	case RailUnknown:
		// mark-processing committed but Submit never reached the rail. Re-send
		// under the SAME reference — that is exactly why the reference is made
		// durable before the call, and why the rail dedups on it.
		s.Orch.Rail.Submit(stl.RailRef, stl.SettlementID, stl.AmountMinor)
		rep.Resubmitted = append(rep.Resubmitted, stl.SettlementID)
	case RailDecided:
		// The rail decided while nobody was listening (driver restart, dropped
		// callback). SettleOutcome is idempotent, so replaying it is safe.
		if err := s.Orch.OnRailResult(ctx, stl.SettlementID, outcome, reason); err != nil {
			rep.Errors = append(rep.Errors, stl.SettlementID+": "+err.Error())
			return
		}
		rep.Recovered = append(rep.Recovered, stl.SettlementID)
	default:
		if s.StaleAfter <= 0 || stl.SubmittedAt.IsZero() || now.Sub(stl.SubmittedAt) <= s.StaleAfter {
			return
		}
		// Deliberately not auto-failed: the money may still move, and resolving
		// it here would be a second source of truth. Staleness is an escalation
		// signal for reconciliation, not a verdict.
		rep.Stale = append(rep.Stale, stl.SettlementID)
	}
}
