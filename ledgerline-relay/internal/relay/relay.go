// Package relay implements cross-shard journal propagation. In a sharded
// ledger a cross-shard payment is split into two single-shard journals
// bridged by inter-shard clearing accounts: the source shard commits its
// side synchronously and emits an event; this relay tails that event stream
// and idempotently submits the mirror journal to the target shard.
//
// This is the event-driven (outbox + relay) alternative to cross-shard 2PC:
// each shard stays independently available and atomic, cross-shard state is
// eventually consistent, and at-least-once delivery + engine dedup gives an
// effectively exactly-once mirror.
package relay

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/ledgerline/ledgerline-relay/internal/engineclient"
	"github.com/ledgerline/ledgerline-relay/internal/stream"
)

const (
	// ClearingOwedPrefix names the source-shard liability account
	// "clearing-owed-<targetShard>"; a credit leg to it is the relay's
	// trigger to mirror funds to <targetShard>.
	ClearingOwedPrefix = "clearing-owed-"
	// ClearingRecvPrefix names the target-shard asset account
	// "clearing-recv-<sourceShard>", the mirror of the source's owed account.
	ClearingRecvPrefix = "clearing-recv-"

	clearingGL = "2900"
	merchantGL = "2200"
)

// ShardClient is the ledger API the relay needs against a single shard.
type ShardClient interface {
	GetAccount(ctx context.Context, id string) (*engineclient.Account, error)
	CreateAccount(ctx context.Context, req engineclient.CreateAccountRequest) (*engineclient.Account, error)
	AssertJournal(ctx context.Context, req engineclient.JournalRequest) (*engineclient.TransferResult, error)
}

// Relay tails one source shard and mirrors cross-shard clearing legs to
// their target shards.
type Relay struct {
	Shards      map[string]ShardClient // shardID -> client
	SourceShard string                 // shard whose stream is tailed; names the recv account
	Logger      *log.Logger
	Retries     int
	RetryDelay  time.Duration
}

// New builds a relay.
func New(sourceShard string, shards map[string]ShardClient) *Relay {
	return &Relay{
		Shards:      shards,
		SourceShard: sourceShard,
		Retries:     5,
		RetryDelay:  200 * time.Millisecond,
	}
}

func (r *Relay) logf(format string, args ...interface{}) {
	if r.Logger != nil {
		r.Logger.Printf(format, args...)
	}
}

// HandleEvent processes one event from the source shard's stream. For every
// credit leg to a clearing-owed-<shard> account it submits the mirror journal
// to <shard>. Idempotent: the mirror's dedup id derives from the source
// journal's, so replays never double-post.
func (r *Relay) HandleEvent(ev stream.Event) {
	if ev.Kind != "journal_applied" {
		return
	}
	for _, ln := range ev.Lines {
		if ln.Direction != "credit" || !strings.HasPrefix(ln.AccountID, ClearingOwedPrefix) {
			continue
		}
		targetShard := strings.TrimPrefix(ln.AccountID, ClearingOwedPrefix)
		if err := r.submitMirror(targetShard, ln.CostCenter, ln.AmountMinor, ln.Currency, ev.DedupID); err != nil {
			r.logf("ERROR mirroring %s to shard %s: %v", ev.DedupID, targetShard, err)
		}
	}
}

// submitMirror posts the target-shard mirror journal:
//
//	Dr clearing-recv-<source>  amount   (asset: target is owed by source)
//	Cr <merchant account>      amount   (target merchant credited)
func (r *Relay) submitMirror(targetShard, merchant string, amount int64, currency, origRef string) error {
	client, ok := r.Shards[targetShard]
	if !ok {
		return fmt.Errorf("no route to shard %q", targetShard)
	}
	if merchant == "" {
		return fmt.Errorf("clearing leg %q missing target merchant (cost_center)", origRef)
	}
	ctx := context.Background()
	recvAccount := ClearingRecvPrefix + r.SourceShard
	if err := r.ensureAccount(ctx, client, recvAccount, currency); err != nil {
		return err
	}

	req := engineclient.JournalRequest{
		DedupID: origRef + "-mirror",
		Lines: []engineclient.JournalLine{
			{AccountID: recvAccount, Direction: "debit", AmountMinor: amount, GLAccount: clearingGL},
			{AccountID: merchant, Direction: "credit", AmountMinor: amount, GLAccount: merchantGL},
		},
	}

	var lastErr error
	for attempt := 0; attempt < r.Retries; attempt++ {
		_, err := client.AssertJournal(ctx, req)
		if err == nil {
			r.logf("mirrored %s -> shard %s (%d %s to %s)", origRef, targetShard, amount, currency, merchant)
			return nil
		}
		lastErr = err
		// A terminal business error (e.g. merchant account missing) won't heal
		// on retry; surface it instead of spinning.
		var le *engineclient.Error
		if errors.As(err, &le) && le.StatusCode != http.StatusBadGateway && le.StatusCode != http.StatusServiceUnavailable {
			return err
		}
		time.Sleep(r.RetryDelay)
	}
	return lastErr
}

func (r *Relay) ensureAccount(ctx context.Context, client ShardClient, id, currency string) error {
	_, err := client.GetAccount(ctx, id)
	if err == nil {
		return nil
	}
	var le *engineclient.Error
	if !errors.As(err, &le) || le.StatusCode != http.StatusNotFound {
		return err
	}
	_, err = client.CreateAccount(ctx, engineclient.CreateAccountRequest{
		AccountID: id, Currency: currency, Unlimited: true, Type: "asset",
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
