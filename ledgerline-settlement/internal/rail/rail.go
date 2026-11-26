// Package rail is a simulated async bank rail. Real ACH/card rails take
// days and can fail or return; this mock reproduces that shape with a
// configurable delay and deterministic failure injection so the settlement
// loop is testable without external infrastructure.
//
// Instructions are keyed by rail reference, not by ledger id, and Submit
// dedups on that reference — the same property a real bank gives you on a
// trace number. That is what makes the driver's sweep safe to re-submit an
// instruction it is unsure about.
package rail

import (
	"sync"
	"time"
)

// Outcome is the rail result delivered to the orchestrator.
type Outcome string

const (
	Settled Outcome = "settled"
	Failed  Outcome = "failed"
)

// State is what the rail knows about a reference, as returned by Query:
// "unknown" (never received), "in_flight" (received, not decided) or
// "decided" (outcome available). Mirrors settlement.RailUnknown &co.
const (
	StateUnknown  = "unknown"
	StateInFlight = "in_flight"
	StateDecided  = "decided"
)

// Rule decides an instruction's outcome from its id and amount.
type Rule func(id string, amount int64) (Outcome, string)

// SettledRule always settles (default happy path).
func SettledRule(string, int64) (Outcome, string) { return Settled, "" }

// FailAmounts fails any instruction whose amount is in the set.
func FailAmounts(amounts map[int64]bool) Rule {
	return func(_ string, amount int64) (Outcome, string) {
		if amounts[amount] {
			return Failed, "simulated rail rejection"
		}
		return Settled, ""
	}
}

type instruction struct {
	id      string
	amount  int64
	state   string
	outcome Outcome
	reason  string
}

// Rail delivers outcomes asynchronously after a delay, and answers status
// queries by reference so a driver that missed a delivery can catch up.
type Rail struct {
	delay   time.Duration
	rule    Rule
	deliver func(id string, o Outcome, reason string)

	mu   sync.Mutex
	refs map[string]*instruction
	wg   sync.WaitGroup
}

// New builds a rail. deliver is called (after delay) with each outcome.
func New(delay time.Duration, rule Rule, deliver func(string, Outcome, string)) *Rail {
	if rule == nil {
		rule = SettledRule
	}
	return &Rail{delay: delay, rule: rule, deliver: deliver, refs: make(map[string]*instruction)}
}

// Submit schedules async processing of a settlement under its rail reference.
// A repeated reference is accepted and ignored: the bank already has it, so
// paying twice would be the bug.
func (r *Rail) Submit(railRef, id string, amount int64) {
	r.mu.Lock()
	if _, seen := r.refs[railRef]; seen {
		r.mu.Unlock()
		return
	}
	r.refs[railRef] = &instruction{id: id, amount: amount, state: StateInFlight}
	r.mu.Unlock()

	r.wg.Add(1)
	time.AfterFunc(r.delay, func() {
		defer r.wg.Done()
		o, reason := r.rule(id, amount)
		r.mu.Lock()
		inst := r.refs[railRef]
		inst.state = StateDecided
		inst.outcome = o
		inst.reason = reason
		r.mu.Unlock()
		r.deliver(id, o, reason)
	})
}

// Query reports what the rail knows about a reference. outcome is Settled or
// Failed only when state is StateDecided.
func (r *Rail) Query(railRef string) (state string, outcome string, reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	inst, ok := r.refs[railRef]
	if !ok {
		return StateUnknown, "", ""
	}
	return inst.state, string(inst.outcome), inst.reason
}

// Forget drops a reference, simulating a rail that never received the submit
// (a driver crash between mark-processing and Submit). Test hook.
func (r *Rail) Forget(railRef string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.refs, railRef)
}

// Wait blocks until all scheduled deliveries have run.
func (r *Rail) Wait() { r.wg.Wait() }
