// Package clearing computes net settlement obligations from gross captured
// transactions. Clearing is the information-flow layer between acquiring
// (gross per-transaction) and settlement (net fund movement): it nets many
// transactions per party into one obligation, reducing rail traffic and cost.
//
// The netting engine here is pure and deterministic (sorted output) so it can
// be exhaustively unit tested and produces identical batches on every replica.
package clearing

import "sort"

// Capture is one gross captured transaction (or refund) flowing into clearing.
// NetMinor is the net amount owed to the merchant for this item: positive for
// a capture (amount - fee), negative for a refund.
//
// Cycle is the settlement period this item BELONGS TO — an immutable
// attribution key assigned by the upstream source (a day index, an hour index,
// or the scheme's batch number). Batching is keyed on Cycle, never on arrival
// time, so a replay re-derives identical batches and a late item keeps the
// cycle it economically belongs to. SourceID names the upstream shard/cluster
// that produced it; the close watermark is the min over contributing sources.
type Capture struct {
	MerchantID string
	Currency   string
	NetMinor   int64
	Ref        string
	Cycle      int64
	SourceID   string
}

// SealKind distinguishes who is certifying completeness of a cycle.
type SealKind string

const (
	// SealAuthoritative comes from the party that owns the data boundary (the
	// acquirer at day-rollover, or the scheme's settlement file). It alone
	// gates the close of a cycle into a settlement-of-record journal.
	SealAuthoritative SealKind = "authoritative"
	// SealProvisional advances the preview frontier (merchant-visible
	// available / fast risk signal) but never finalises a batch.
	SealProvisional SealKind = "provisional"
)

// Seal declares "every capture with cycle <= Cycle from SourceID/Currency is
// durably recorded; none earlier will arrive." It is the external completeness
// signal that drives the watermark, replacing any guess at event-time lateness.
type Seal struct {
	SourceID string   `json:"source_id"`
	Currency string   `json:"currency"`
	Cycle    int64    `json:"cycle"`
	Kind     SealKind `json:"kind"`
}

// CycleRef identifies one open (currency, cycle) bucket that is ready to close.
type CycleRef struct {
	Currency string
	Cycle    int64
}

// NetPosition is the netted obligation for one (merchant, currency) over a
// clearing cycle.
type NetPosition struct {
	MerchantID string `json:"merchant_id"`
	Currency   string `json:"currency"`
	NetMinor   int64  `json:"net_minor"`
	Count      int    `json:"count"`
}

// Net groups captures by (merchant, currency), sums their net amounts, and
// returns positions sorted by (merchant, currency) for determinism. Positions
// that net to exactly zero are still returned (a fully-refunded merchant) so
// the clearing journal can zero out the gross payable.
func Net(captures []Capture) []NetPosition {
	type key struct{ merchant, currency string }
	agg := make(map[key]*NetPosition)
	for _, c := range captures {
		k := key{c.MerchantID, c.Currency}
		p, ok := agg[k]
		if !ok {
			p = &NetPosition{MerchantID: c.MerchantID, Currency: c.Currency}
			agg[k] = p
		}
		p.NetMinor += c.NetMinor
		p.Count++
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
	return out
}

// Batch is the output of a clearing close: the net positions to settle plus the
// cycle it belongs to and whether it is the final batch or a late adjustment.
type Batch struct {
	BatchID   string        `json:"batch_id"`
	Currency  string        `json:"currency"`
	Cycle     int64         `json:"cycle"`
	Kind      string        `json:"kind"` // "final" | "adjust"
	Positions []NetPosition `json:"positions"`
	Count     int           `json:"count"`
}
