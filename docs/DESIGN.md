# Design

## Goals
Never double-charge, never lose or invent money, survive crashes and retries, and be able to prove the books balance.

## Data model (Cassandra, query-first)
| Table | Key | Why |
|---|---|---|
| `payments` | `payment_id` | status changes only via LWT CAS |
| `payments_by_merchant` | `(merchant) , created_at DESC` | dashboard list; rows fetched from `payments` |
| `idempotency` | `(merchant), idem_key` | LWT claim; TTL 24h |
| `orders` | `(merchant), order_id` | CAS `ACTIVE→PAYING` guards one live attempt |
| `ledger_entries` / `ledger_by_txn` | `(account), txn, leg` / `(txn), leg` | same facts, two access patterns; deterministic keys make posting an idempotent upsert |
| `merchant_balance` + `balance_applied` | merchant / txn | versioned CAS row + per-txn dedupe marker |
| `webhook_outbox` | `(bucket), event_id` | `IF NOT EXISTS` so re-drives never reset a delivered event |
| `pending_work` | `(kind), id` | "started but not finished" markers for the sweeper |

## Payment flow
1. Validate; claim `Idempotency-Key` (**LWT**). Loser: same body → replay original result; different body → 422.
2. Lock order `ACTIVE→PAYING` (**LWT**). Loss → 409 and release the key.
3. Insert payment `CREATED` + pending marker.
4. `Drive()`: `CREATED→PENDING→SUCCESS/FAILED`, every hop a CAS.
5. Success: post ledger (logged batch) → outbox event → credit balance → mark order PAID → clear pending marker.

Every step in 4–5 is **idempotent**, so `Drive()` can be re-run by the request thread *and* the sweeper concurrently or after a crash.

## Failure analysis
| Failure | Outcome |
|---|---|
| Client retries / double-clicks | replay, no second charge |
| Process dies after PENDING | pending marker remains; sweeper (any instance) re-drives within ~10s |
| Dies after SUCCESS, before ledger | same: status SUCCESS + marker ⇒ `Drive` posts ledger |
| Dies between ledger and balance credit | re-drive re-posts (upsert) and applies credit once (marker). Crash between marker and CAS under-credits; reconciliation detects drift, repair restores from ledger. Fails toward **under**-credit |
| Two workers race | CAS decides the owner; loser reloads |
| Webhook endpoint down | outbox retries with exponential backoff, DEAD after 5; receivers dedupe on `X-Webhook-Id` |
| Concurrent payouts/refunds | balance CAS with version; cannot overspend |

## Why LWT only on hot spots
LWT = Paxos (~4 round trips). Used for the few decisions that need linearizability: idempotency claim, order lock, status transitions, balance CAS. Everything else is plain upserts.

## Known gaps / what I'd do next
- Single outbox partition and unsharded `pending_work`; shard by `bucket = hash(id) % N` at scale, with SizeTiered/TWCS tuned for TTL'd rows.
- Balance crash window between dedupe marker and CAS (detected + repaired by reconciliation). A production system would put balance mutations behind a single-writer-per-merchant actor or a relational store.
- Dashboard auth uses a static API key; real systems need scoped keys, rotation, and request signing.
- Refunds are full only; no partial refunds, disputes, or settlements schedule.
- Replication factor 1 in the demo. Production would use RF=3 with `LOCAL_QUORUM` and multi-DC consideration for LWT (`LOCAL_SERIAL`).
