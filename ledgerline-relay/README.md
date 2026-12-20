# ledgerline-relay

The **cross-shard journal propagation** service. In a sharded ledger a
cross-shard payment is split into two single-shard journals bridged by
inter-shard clearing accounts. The source shard commits its side
synchronously and emits an event; this relay tails that event stream and
**idempotently mirrors** the journal to the target shard.

This is the event-driven (outbox + relay) alternative to cross-shard 2PC:
each shard stays independently available and atomic, cross-shard state is
eventually consistent, and **at-least-once delivery + engine dedup = an
effectively exactly-once mirror**.

## How it works

```
① source shard P commits (single-shard atomic):
     Dr scheme-receivable       100
        Cr clearing-owed-B        97   (cost_center = merchant-B-payable)
        Cr fee-revenue              3
   → P emits journal_applied event

② relay tails P's stream, sees the credit leg to "clearing-owed-B"

③ relay submits the mirror to shard B (idempotent, dedup = <ref>-mirror):
     Dr clearing-recv-P          97   (auto-created on B)
        Cr merchant-B-payable      97
```

The clearing accounts mirror each other (P owes B / B is owed by P); the
**global invariant is that all inter-shard clearing accounts net to zero**
once propagation completes. The transient imbalance during propagation is the
cross-shard "in-flight pending".

## Trigger convention

A credit leg to an account named `clearing-owed-<targetShard>` triggers a
mirror to `<targetShard>`. The leg's `cost_center` carries the target merchant
account; the mirror's debit account is `clearing-recv-<sourceShard>`.

## Guarantees

| Property | Mechanism |
|---|---|
| Per-shard atomicity | each side is one raft journal on its own shard |
| Cross-shard exactly-once effect | mirror dedup id = `<sourceRef>-mirror` (engine dedups) |
| No loss | relay re-tails from index 0 on restart; replay is idempotent |
| Transient failure | inline retry; permanent failures logged for investigation |
| Convergence check | clearing accounts net to zero (reconciliation) |

## Running

```sh
go build -o bin/relay ./cmd/relay
./bin/relay -source-shard P -shards "P=127.0.0.1:8001;B=127.0.0.1:8011"
```

Flags: `-source-shard` (shard to tail), `-shards` (id=nodes routing table),
`-api-key`, `-http-addr` (health).

## Known limitations (demo-grade)

- Tails a **single source shard**; a multi-source relay would track per-shard
  watermarks and name recv accounts per source.
- The relay's stream watermark is in-memory — on restart it re-tails from 0
  and relies on engine dedup for idempotency (correct but re-does work).
- No dead-letter queue: a permanently failing mirror (e.g. missing merchant
  account) is logged, not parked for retry/alerting.
- Clearing accounts are created lazily per (source, target, currency); no
  lifecycle/GC for unused ones.
- Cross-shard net-zero is verified by reconciliation, not enforced inline.