package relay

import (
	"context"
	"net/http"
	"testing"

	"github.com/ledgerline/ledgerline-relay/internal/engineclient"
	"github.com/ledgerline/ledgerline-relay/internal/stream"
)

type stubShard struct {
	accounts map[string]*engineclient.Account
	journals map[string]engineclient.JournalRequest // by dedup (idempotent)
	order    []string
	failN    int // fail the first N AssertJournal calls with a transient 502
	attempts int
}

func newStubShard() *stubShard {
	return &stubShard{accounts: make(map[string]*engineclient.Account), journals: make(map[string]engineclient.JournalRequest)}
}

func (s *stubShard) GetAccount(ctx context.Context, id string) (*engineclient.Account, error) {
	if a, ok := s.accounts[id]; ok {
		return a, nil
	}
	return nil, &engineclient.Error{StatusCode: http.StatusNotFound, Code: "account_not_found"}
}

func (s *stubShard) CreateAccount(ctx context.Context, req engineclient.CreateAccountRequest) (*engineclient.Account, error) {
	a := &engineclient.Account{AccountID: req.AccountID, Currency: req.Currency, Unlimited: req.Unlimited, Type: req.Type}
	s.accounts[req.AccountID] = a
	return a, nil
}

func (s *stubShard) AssertJournal(ctx context.Context, req engineclient.JournalRequest) (*engineclient.TransferResult, error) {
	s.attempts++
	if s.attempts <= s.failN {
		return nil, &engineclient.Error{StatusCode: http.StatusBadGateway, Code: "internal", Message: "transient"}
	}
	if _, seen := s.journals[req.DedupID]; seen {
		return &engineclient.TransferResult{Status: "duplicate"}, nil
	}
	s.journals[req.DedupID] = req
	s.order = append(s.order, req.DedupID)
	return &engineclient.TransferResult{Status: "applied"}, nil
}

func crossShardEvent() stream.Event {
	return stream.Event{
		RaftIndex: 7, Kind: "journal_applied", DedupID: "txn123-P",
		Lines: []stream.Line{
			{AccountID: "scheme-receivable", Direction: "debit", AmountMinor: 10000, Currency: "USD", GLAccount: "1100"},
			{AccountID: "clearing-owed-B", Direction: "credit", AmountMinor: 9700, Currency: "USD", GLAccount: "2900", CostCenter: "merchant-B-payable"},
			{AccountID: "fee-revenue", Direction: "credit", AmountMinor: 300, Currency: "USD", GLAccount: "4000"},
		},
	}
}

func newTestRelay(shards map[string]ShardClient) *Relay {
	return New("P", shards)
}

func TestHandleEvent_MirrorsClearingLeg(t *testing.T) {
	shardB := newStubShard()
	shardB.accounts["merchant-B-payable"] = &engineclient.Account{AccountID: "merchant-B-payable", Currency: "USD"}
	r := newTestRelay(map[string]ShardClient{"B": shardB})

	r.HandleEvent(crossShardEvent())

	mirror, ok := shardB.journals["txn123-P-mirror"]
	if !ok {
		t.Fatalf("mirror journal not submitted; got %v", shardB.order)
	}
	if len(mirror.Lines) != 2 {
		t.Fatalf("expected 2 legs, got %d", len(mirror.Lines))
	}
	// Dr clearing-recv-P / Cr merchant-B-payable
	if mirror.Lines[0].AccountID != "clearing-recv-P" || mirror.Lines[0].Direction != "debit" || mirror.Lines[0].AmountMinor != 9700 {
		t.Errorf("debit leg wrong: %+v", mirror.Lines[0])
	}
	if mirror.Lines[1].AccountID != "merchant-B-payable" || mirror.Lines[1].Direction != "credit" || mirror.Lines[1].AmountMinor != 9700 {
		t.Errorf("credit leg wrong: %+v", mirror.Lines[1])
	}
	// relay auto-created the recv account on the target shard
	if _, ok := shardB.accounts["clearing-recv-P"]; !ok {
		t.Errorf("clearing-recv-P should be auto-created on target shard")
	}
}

func TestHandleEvent_IdempotentReplay(t *testing.T) {
	shardB := newStubShard()
	shardB.accounts["merchant-B-payable"] = &engineclient.Account{AccountID: "merchant-B-payable", Currency: "USD"}
	r := newTestRelay(map[string]ShardClient{"B": shardB})

	r.HandleEvent(crossShardEvent())
	r.HandleEvent(crossShardEvent()) // replay (e.g. relay restart re-tails)

	if len(shardB.order) != 1 {
		t.Errorf("replay must not double-post; journals = %v", shardB.order)
	}
}

func TestHandleEvent_IgnoresNonClearingJournals(t *testing.T) {
	shardB := newStubShard()
	r := newTestRelay(map[string]ShardClient{"B": shardB})
	ev := stream.Event{
		Kind: "journal_applied", DedupID: "local-1",
		Lines: []stream.Line{
			{AccountID: "a", Direction: "debit", AmountMinor: 100, Currency: "USD"},
			{AccountID: "b", Direction: "credit", AmountMinor: 100, Currency: "USD"},
		},
	}
	r.HandleEvent(ev)
	if len(shardB.order) != 0 {
		t.Errorf("non-clearing journal must not mirror: %v", shardB.order)
	}
}

func TestHandleEvent_NoRouteLogsAndContinues(t *testing.T) {
	r := newTestRelay(map[string]ShardClient{}) // no shard "B"
	// must not panic; mirror simply can't be delivered (relies on replay/retry)
	r.HandleEvent(crossShardEvent())
}

func TestSubmitMirror_RetriesTransientFailure(t *testing.T) {
	shardB := newStubShard()
	shardB.accounts["merchant-B-payable"] = &engineclient.Account{AccountID: "merchant-B-payable", Currency: "USD"}
	shardB.failN = 2 // first 2 attempts fail transiently
	r := newTestRelay(map[string]ShardClient{"B": shardB})
	r.RetryDelay = 0

	r.HandleEvent(crossShardEvent())

	if _, ok := shardB.journals["txn123-P-mirror"]; !ok {
		t.Errorf("mirror should succeed after retries; attempts=%d", shardB.attempts)
	}
	if shardB.attempts < 3 {
		t.Errorf("expected >=3 attempts (2 fail + 1 success), got %d", shardB.attempts)
	}
}

func TestHandleEvent_MissingMerchantCostCenter(t *testing.T) {
	shardB := newStubShard()
	r := newTestRelay(map[string]ShardClient{"B": shardB})
	ev := stream.Event{
		Kind: "journal_applied", DedupID: "txn-nocc",
		Lines: []stream.Line{
			{AccountID: "clearing-owed-B", Direction: "credit", AmountMinor: 100, Currency: "USD"}, // no CostCenter
		},
	}
	r.HandleEvent(ev)
	if len(shardB.order) != 0 {
		t.Errorf("missing target merchant must not mirror: %v", shardB.order)
	}
}
