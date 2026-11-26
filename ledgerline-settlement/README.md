# ledgerline-settlement

The async bank-settlement driver for a `ledgerline-raft` cluster.

## Fat-ledger design: the lifecycle lives in the FSM

Unlike a thin orchestrator that keeps settlement state in its own (volatile)
store, here the **settlement state machine lives inside the ledger FSM**, so
in-flight state is **raft-durable** and survives crashes:

```
pending -> processing -> posted
        \-> voided      \-> voided
pending/processing -> expired   (deterministic sweep)
```

This service holds **no authoritative state** — it submits commands to the
engine and drives a simulated rail. If it crashes, nothing is lost: the
in-flight settlements are recoverable from the ledger via
`GET /v1/settlements/in-flight`, and the **sweep** re-derives its whole work
queue from that list (see below).

> Core invariant: **ledger atomicity ≠ settlement atomicity.** Banks give no
> cross-rail 2PC, so rail outcomes drive *compensating* ledger transitions
> (void the reservation / reverse the posted entry), never a rollback.

## Rail references: why the ref is durable *before* the call

`mark-processing` **requires** a `rail_ref` — the reference the external rail
knows this instruction by (an ACH trace number, a card RRN). The driver writes
it into the ledger *first*, then calls the rail:

```
mark-processing(rail_ref) ──commits──> [CRASH HERE] ──> Rail.Submit(rail_ref)
        ▲ ledger knows the ref                  ▲ rail may or may not have it
```

That ordering is what makes the gap recoverable: after a restart the sweep asks
the rail `Query(rail_ref)` and can tell "never received" (re-send under the
*same* ref — the bank dedups) from "already decided" (apply the outcome whose
callback was lost). Without a durable ref, an in-flight instruction is
unqueryable and the only safe options are double-pay or manual intervention.

The engine also enforces **global uniqueness of `rail_ref`** (409 on reuse):
two instructions sharing a reference would be collapsed into one payment by the
bank's own dedup. Expiry never frees a ref, because the rail may still be
holding it.

`submitted_at` is stamped from the **replicated log clock**, not a wall clock,
so every replica records the identical value on replay.

## The two flows (asymmetric by design)

| | withdrawal (**optimistic post**) | deposit (**late-tolerant**) |
|---|---|---|
| pending | intent only, no balance | intent only, no balance |
| processing | **posted immediately** (debit user) | still nothing (not spendable) |
| posted (settled) | no change (already posted) | credited (now spendable) |
| voided (failed) | **reverse** the post (credit back) | nothing to undo |
| expired | only *pending* expires; processing stays posted | pending/processing expire; a **late settled re-credits** |

**Only optimistically move balance in the direction that reduces the user's
available funds.** A withdrawal posts at submission (no expirable reservation →
no double-spend race); a deposit is not spendable until confirmed, and a rail
confirmation that arrives *after* expiry is still honored (the money really
arrived, so it is credited).

## How it drives the engine

| Step | Engine command |
|---|---|
| create | `POST /v1/settlements` (FSM records `pending`) |
| submit to rail | `POST /v1/settlements/{id}/mark-processing` **with `rail_ref`** (withdrawal **posts here**, `submitted_at` stamped) |
| rail settled | `settle-outcome` `{outcome:"settled"}` → `posted` (deposit credits; late-after-expiry honored) |
| rail failed | `settle-outcome` `{outcome:"failed"}` → `voided` (withdrawal reverses) |
| delayed return | `POST /v1/settlements/{id}/return` → reverses the posted entry |
| rail timeout | deterministic FSM sweep → `expired` (withdrawal processing stays posted) |

Every command is idempotent (engine dedup), so re-delivery and crash-recovery
re-driving are safe.

## 结算巡检 — the settlement sweep

Two different sweeps, at two different layers:

| | FSM expiry sweep | driver sweep (`internal/settlement/sweeper.go`) |
|---|---|---|
| where | inside `Apply`, every log entry | this service, on a ticker |
| clock | replicated log clock (**must** be deterministic) | wall clock (only issues idempotent commands) |
| job | release expired reservations | reconcile ledger vs rail, re-drive what stalled |
| verdict | yes — sets `expired` | **no** — never resolves an in-flight settlement |

Each patrol reads `GET /v1/settlements/in-flight` and, per settlement:

| Ledger state | Rail says | Action | Report field |
|---|---|---|---|
| `pending` | — | crashed between create and mark-processing → drive it (ref is derived, so it is the ref the original driver would have used) | `driven` |
| `processing` | `unknown` | Submit never landed → re-send under the **same** `rail_ref` | `resubmitted` |
| `processing` | `decided` | callback was lost → apply the outcome (idempotent) | `recovered` |
| `processing` | `in_flight` | nothing; if older than `-sweep-stale-after`, **report only** | `stale` |

Staleness is deliberately not auto-resolved: the money may still move, and
resolving it in the driver would create a second source of truth. It is an
escalation signal for reconciliation/ops.

Because every action is keyed by `DedupID` on the engine and by `rail_ref` on
the rail, **several instances may sweep concurrently** and overlapping patrols
collapse into one — no leader election needed in a stateless driver.

## Simulated rail

`internal/rail` reproduces async delay + deterministic failure injection
(`-rail-delay`, `-fail-amounts`). A delayed return is simulated via the
`/return` endpoint.

Instructions are keyed by **rail reference** and `Submit` dedups on it, so a
sweep re-send cannot pay twice. `Query(ref)` reports `unknown` / `in_flight` /
`decided` — the window the sweep uses to catch up on a missed delivery.

## API (this service)

| Endpoint | Purpose |
|---|---|
| `POST /v1/deposits` / `POST /v1/withdrawals` | create `{dedup_id, account_id, amount_minor, currency}` |
| `GET /v1/settlements/{id}` | read state (proxied from the engine FSM) |
| `POST /v1/settlements/{id}/return` | simulate a delayed rail return → reversal |
| `POST /v1/admin/sweep` | run one patrol now, returning the `SweepReport` |
| `GET /healthz` | liveness |

## Running

```sh
go build -o bin/settlement .
./bin/settlement -http-addr 127.0.0.1:8680 \
  -ledger-nodes 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 \
  -rail-delay 1s -fail-amounts 13 \
  -sweep-interval 30s -sweep-stale-after 24h
```

`-sweep-interval 0` disables the background patrol (the `POST /v1/admin/sweep`
endpoint still works).

A `bank-clearing` unlimited asset account is auto-created as the external-bank
nexus.

## Known limitations (demo-grade)

- **Spent-funds deposit returns are blocked, not absorbed.** Reversing a
  deposit credit debits the user; if already spent, the engine refuses to
  overdraw (422) — a credit-loss break a real system resolves with a
  loss/receivable account. The e2e asserts this protection.
- **Simulated rail only**; single-currency nexus; no bank-statement
  reconciliation, risk-based availability grading, or dunning.
- The settlement *driver* is stateless, but the simulated rail's in-memory
  timers are not persisted (a real rail is an external durable system). A
  consequence for the sweep: if the whole process restarts, the rail has
  forgotten everything, so genuinely-submitted instructions read as `unknown`
  and get re-sent. Against a real bank that re-send is absorbed by its own
  trace-number dedup; against this mock it simply starts a fresh timer.
- The sweep reconciles **ledger vs rail** only. A return that arrives after
  `posted` still needs `POST /v1/settlements/{id}/return`; there is no
  bank-statement file feeding it automatically.