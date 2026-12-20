package clearing

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"sort"
	"sync"

	"github.com/ledgerline/ledgerline-clearing/internal/engineclient"
)

// Engine is the ledger API clearing needs.
type Engine interface {
	CreateAccount(ctx context.Context, req engineclient.CreateAccountRequest) (*engineclient.Account, error)
	GetAccount(ctx context.Context, id string) (*engineclient.Account, error)
	AssertJournal(ctx context.Context, req engineclient.JournalRequest) (*engineclient.TransferResult, error)
}

// Service accumulates gross captures, attributes each to a settlement cycle, and
// closes a cycle into a clearing journal (Dr merchant-payable / Cr
// clearing-suspense) ONLY once an authoritative watermark proves that cycle is
// complete. The watermark is the minimum, over the sources that actually
// contributed captures to a cycle, of their latest authoritative seal, plus a
// grace margin — so one lagging source holds the whole cycle open (no omission).
// Late items are never merged into an already-closed cycle; they post an
// append-only adjustment journal, preserving history and the conservation
// invariant.
//
// All state is a deterministic projection of the event stream (captures +
// seals), so a restart rebuilds it by replay, and the cycle-keyed dedup id
// (clr-{currency}-{cycle}) makes re-posting a no-op — the batch is exactly-once.
type Service struct {
	Engine          Engine
	PayableAccount  string // merchant-payable (gross, credited by acquiring)
	SuspenseAccount string // clearing-suspense (net, ready to settle)
	Logger          *log.Logger

	// Grace is how many cycles past one a bucket must wait before it can
	// close, folding stragglers into the same batch. 0 trusts the authoritative
	// seal to certify completeness on its own.
	Grace         int64
	DefaultSource string

	mu sync.Mutex

	seenRef  map[string]bool
	open     map[string]map[int64][]Capture       // currency -> cycle -> captures awaiting close
	late     map[string]map[int64][]Capture       // currency -> cycle -> captures that arrived after close
	closed   map[string]map[int64]bool            // currency -> cycle -> finalised
	sources  map[string]map[int64]map[string]bool // currency -> cycle -> contributing source set
	frontier map[string]map[string]int64          // source -> currency -> authoritative sealed cycle
	preview  map[string]map[string]int64          // source -> currency -> provisional sealed cycle

	batches       []Batch
	ingestedNet   map[string]int64
	clearedNet    map[string]int64
	ingestedCount map[string]int
	clearedCount  map[string]int
}

// NewService builds a clearing service with default account names and no grace.
func NewService(engine Engine) *Service {
	return &Service{
		Engine:          engine,
		PayableAccount:  "merchant-payable",
		SuspenseAccount: "clearing-suspense",
		DefaultSource:   "default",
		seenRef:         make(map[string]bool),
		open:            make(map[string]map[int64][]Capture),
		late:            make(map[string]map[int64][]Capture),
		closed:          make(map[string]map[int64]bool),
		sources:         make(map[string]map[int64]map[string]bool),
		frontier:        make(map[string]map[string]int64),
		preview:         make(map[string]map[string]int64),
		ingestedNet:     make(map[string]int64),
		clearedNet:      make(map[string]int64),
		ingestedCount:   make(map[string]int),
		clearedCount:    make(map[string]int),
	}
}

func (s *Service) norm(src string) string {
	if src == "" {
		return s.DefaultSource
	}
	return src
}

// Ingest records a gross capture (or refund). Idempotent on Ref so event-stream
// replay never double-counts. The capture lands in its OWN cycle bucket, not
// "now": if that cycle is already closed the item is routed to the late bucket
// for an append-only adjustment rather than reopening history.
func (s *Service) Ingest(c Capture) {
	s.mu.Lock()
	defer s.mu.Unlock()
	src := s.norm(c.SourceID)
	if c.Ref != "" {
		if s.seenRef[c.Ref] {
			return
		}
		s.seenRef[c.Ref] = true
	}
	c.SourceID = src
	if cm, ok := s.closed[c.Currency]; ok && cm[c.Cycle] {
		if s.late[c.Currency] == nil {
			s.late[c.Currency] = make(map[int64][]Capture)
		}
		s.late[c.Currency][c.Cycle] = append(s.late[c.Currency][c.Cycle], c)
	} else {
		if s.open[c.Currency] == nil {
			s.open[c.Currency] = make(map[int64][]Capture)
		}
		s.open[c.Currency][c.Cycle] = append(s.open[c.Currency][c.Cycle], c)
		if s.sources[c.Currency] == nil {
			s.sources[c.Currency] = make(map[int64]map[string]bool)
		}
		if s.sources[c.Currency][c.Cycle] == nil {
			s.sources[c.Currency][c.Cycle] = make(map[string]bool)
		}
		s.sources[c.Currency][c.Cycle][src] = true
	}
	s.ingestedNet[c.Currency] += c.NetMinor
	s.ingestedCount[c.Currency]++
}

// IngestSeal advances the authoritative (or provisional) frontier for a source,
// monotonically: a seal for an older/equal cycle than already recorded is ignored,
// so the watermark never regresses and a closed cycle cannot be reopened.
func (s *Service) IngestSeal(seal Seal) {
	s.mu.Lock()
	defer s.mu.Unlock()
	src := s.norm(seal.SourceID)
	target := s.frontier
	if seal.Kind == SealProvisional {
		target = s.preview
	}
	if target[src] == nil {
		target[src] = make(map[string]int64)
	}
	if existing, ok := target[src][seal.Currency]; ok && existing >= seal.Cycle {
		return
	}
	target[src][seal.Currency] = seal.Cycle
}

// Pending returns every not-yet-cleared capture (open buckets plus late ones).
func (s *Service) Pending() []Capture {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Capture
	for _, ccy := range sortedCurrencyKeys(s.open) {
		for _, cyc := range sortedCycleKeys(s.open[ccy]) {
			out = append(out, s.open[ccy][cyc]...)
		}
	}
	for _, ccy := range sortedCurrencyKeys(s.late) {
		for _, cyc := range sortedCycleKeys(s.late[ccy]) {
			out = append(out, s.late[ccy][cyc]...)
		}
	}
	return out
}

// Batches returns recorded clearing batches in close order.
func (s *Service) Batches() []Batch {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Batch, len(s.batches))
	copy(out, s.batches)
	return out
}

// finalizableLocked reports whether cycle ccy/cyc is provably complete: every
// source that contributed captures to it has authoritatively sealed through
// cyc+Grace. A source with no seal yet blocks (min-over-sources).
func (s *Service) finalizableLocked(ccy string, cyc int64) bool {
	srcs := s.sources[ccy][cyc]
	if len(srcs) == 0 {
		return false
	}
	for src := range srcs {
		f, ok := s.frontier[src][ccy]
		if !ok || f < cyc+s.Grace {
			return false
		}
	}
	return true
}

// ReadyCycles lists the open (currency, cycle) buckets the watermark says can
// close now, without posting anything — useful for dry inspection and tests.
func (s *Service) ReadyCycles() []CycleRef {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []CycleRef
	for _, ccy := range sortedCurrencyKeys(s.open) {
		for _, cyc := range sortedCycleKeys(s.open[ccy]) {
			if s.finalizableLocked(ccy, cyc) {
				out = append(out, CycleRef{Currency: ccy, Cycle: cyc})
			}
		}
	}
	return out
}

// CloseReadyCycles posts clearing journals for every cycle the authoritative
// watermark has proven complete, plus any late-adjustment buckets. Returns the
// batches closed. Cycles whose contributing sources have not all sealed stay
// open — a lagging partition never gets under-batched.
func (s *Service) CloseReadyCycles(ctx context.Context) ([]Batch, error) {
	return s.closeCycles(ctx, false)
}

// RunClearing force-closes every open bucket immediately regardless of the
// watermark (an admin/legacy "settle everything now"), then flushes late
// adjustments. Kept for manual triggers and single-batch use; the production
// path is CloseReadyCycles. Returns an aggregate batch across what it closed.
func (s *Service) RunClearing(ctx context.Context) (*Batch, error) {
	batches, err := s.closeCycles(ctx, true)
	agg := aggregateBatches(batches)
	return &agg, err
}

type planItem struct {
	ccy   string
	cycle int64
	caps  []Capture
	kind  string // "final" | "adjust"
}

type posted struct {
	item planItem
	b    Batch
	net  int64
}

func (s *Service) closeCycles(ctx context.Context, force bool) ([]Batch, error) {
	// Phase 1: decide the plan under the lock, snapshotting captures.
	s.mu.Lock()
	var plan []planItem
	for _, ccy := range sortedCurrencyKeys(s.open) {
		for _, cyc := range sortedCycleKeys(s.open[ccy]) {
			if force || s.finalizableLocked(ccy, cyc) {
				plan = append(plan, planItem{ccy, cyc, cloneCaps(s.open[ccy][cyc]), "final"})
			}
		}
	}
	for _, ccy := range sortedCurrencyKeys(s.late) {
		for _, cyc := range sortedCycleKeys(s.late[ccy]) {
			if len(s.late[ccy][cyc]) > 0 {
				plan = append(plan, planItem{ccy, cyc, cloneCaps(s.late[ccy][cyc]), "adjust"})
			}
		}
	}
	s.mu.Unlock()

	// Phase 2: post journals outside the lock (network calls), collecting results.
	var done []posted
	for _, it := range plan {
		b, net, err := s.postClearingJournal(ctx, it, it.caps)
		if err != nil {
			s.commit(done) // keep the ones already durably posted
			return batchesOf(done), err
		}
		done = append(done, posted{it, b, net})
	}

	// Phase 3: commit state transitions under the lock.
	s.commit(done)
	return batchesOf(done), nil
}

// postClearingJournal nets the captures for one (currency, cycle) and, if the
// net is non-zero, records a single Dr payable / Cr suspense journal keyed by a
// cycle-derived dedup id. It does not mutate service state (the caller commits).
func (s *Service) postClearingJournal(ctx context.Context, it planItem, caps []Capture) (Batch, int64, error) {
	positions := Net(caps)
	var net int64
	for _, p := range positions {
		net += p.NetMinor
	}
	batchID := fmt.Sprintf("clr-%s-%d", it.ccy, it.cycle)
	dedup := batchID
	if it.kind == "adjust" {
		dedup = batchID + "-adjust"
	}
	if net != 0 {
		if err := s.ensureSuspense(ctx, it.ccy); err != nil {
			return Batch{}, 0, err
		}
		// Netting reclassification: Dr merchant-payable / Cr clearing-suspense.
		if _, err := s.Engine.AssertJournal(ctx, engineclient.JournalRequest{
			DedupID: dedup,
			Lines: []engineclient.JournalLine{
				{AccountID: s.PayableAccount, Direction: "debit", AmountMinor: net, GLAccount: "2200"},
				{AccountID: s.SuspenseAccount, Direction: "credit", AmountMinor: net, GLAccount: "2300"},
			},
		}); err != nil {
			return Batch{}, 0, fmt.Errorf("clearing journal %s: %w", dedup, err)
		}
	}
	b := Batch{BatchID: dedup, Currency: it.ccy, Cycle: it.cycle, Kind: it.kind, Positions: positions, Count: len(caps)}
	return b, net, nil
}

func (s *Service) commit(rs []posted) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range rs {
		if p.item.kind == "final" {
			if s.closed[p.item.ccy] == nil {
				s.closed[p.item.ccy] = make(map[int64]bool)
			}
			s.closed[p.item.ccy][p.item.cycle] = true
			delete(s.open[p.item.ccy], p.item.cycle)
		} else {
			delete(s.late[p.item.ccy], p.item.cycle)
		}
		s.clearedNet[p.item.ccy] += p.net
		s.clearedCount[p.item.ccy] += len(p.item.caps)
		s.batches = append(s.batches, p.b)
	}
	if s.Logger != nil && len(rs) > 0 {
		s.Logger.Printf("clearing committed %d batches", len(rs))
	}
}

// Watermarks returns, per currency, the min authoritative frontier across the
// sources with captures in currently-open cycles; -1 means "not all sources
// sealed yet" (nothing is closeable). Provisional seals are deliberately excluded.
func (s *Service) Watermarks() map[string]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]int64)
	for _, ccy := range sortedCurrencyKeys(s.open) {
		srcSet := make(map[string]bool)
		for cyc := range s.open[ccy] {
			for src := range s.sources[ccy][cyc] {
				srcSet[src] = true
			}
		}
		if len(srcSet) == 0 {
			out[ccy] = -1
			continue
		}
		min := int64(1 << 62)
		blocked := false
		for src := range srcSet {
			f, ok := s.frontier[src][ccy]
			if !ok {
				blocked = true
				break
			}
			if f < min {
				min = f
			}
		}
		if blocked {
			out[ccy] = -1
		} else {
			out[ccy] = min
		}
	}
	return out
}

// Audit verifies the conservation invariant: once nothing is open or late, every
// ingested capture's value and count has been reflected in exactly one posted
// batch (final + adjustments). Any mismatch is a double-count or omission.
func (s *Service) Audit() (bool, []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var problems []string
	for _, ccy := range sortedCurrencyKeys(s.ingestedNet) {
		if len(s.open[ccy]) > 0 || len(s.late[ccy]) > 0 {
			continue // not fully cleared yet; nothing to verify
		}
		if s.ingestedNet[ccy] != s.clearedNet[ccy] {
			problems = append(problems, fmt.Sprintf("%s net mismatch: ingested=%d cleared=%d", ccy, s.ingestedNet[ccy], s.clearedNet[ccy]))
		}
		if s.ingestedCount[ccy] != s.clearedCount[ccy] {
			problems = append(problems, fmt.Sprintf("%s count mismatch: ingested=%d cleared=%d", ccy, s.ingestedCount[ccy], s.clearedCount[ccy]))
		}
	}
	sort.Strings(problems)
	return len(problems) == 0, problems
}

func (s *Service) ensureSuspense(ctx context.Context, currency string) error {
	_, err := s.Engine.GetAccount(ctx, s.SuspenseAccount)
	if err == nil {
		return nil
	}
	var le *engineclient.Error
	if !errors.As(err, &le) || le.StatusCode != http.StatusNotFound {
		return err
	}
	_, err = s.Engine.CreateAccount(ctx, engineclient.CreateAccountRequest{
		AccountID: s.SuspenseAccount, Currency: currency, Unlimited: true, Type: "liability",
	})
	if err != nil {
		var ce *engineclient.Error
		if errors.As(err, &ce) && ce.Code == "account_exists" {
			return nil
		}
		return err
	}
	return nil
}

func aggregateBatches(batches []Batch) Batch {
	type key struct{ merchant, currency string }
	agg := make(map[key]*NetPosition)
	total := 0
	for _, b := range batches {
		total += b.Count
		for _, p := range b.Positions {
			k := key{p.MerchantID, p.Currency}
			if existing, ok := agg[k]; ok {
				existing.NetMinor += p.NetMinor
				existing.Count += p.Count
			} else {
				cp := p
				agg[k] = &cp
			}
		}
	}
	out := make([]NetPosition, 0, len(agg))
	for _, p := range agg {
		out = append(out, *p)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].MerchantID != out[j].MerchantID {
			return out[i].MerchantID < out[j].MerchantID
		}
		return out[i].Currency < out[j].Currency
	})
	return Batch{BatchID: "clr-run", Kind: "final", Positions: out, Count: total}
}

func batchesOf(rs []posted) []Batch {
	out := make([]Batch, 0, len(rs))
	for _, p := range rs {
		out = append(out, p.b)
	}
	return out
}

func cloneCaps(caps []Capture) []Capture {
	out := make([]Capture, len(caps))
	copy(out, caps)
	return out
}

func sortedCurrencyKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func sortedCycleKeys[V any](m map[int64]V) []int64 {
	out := make([]int64, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
