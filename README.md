# payments-go: a mini payment gateway + payouts platform

Go + **Cassandra**. Hosted checkout, payments, refunds, bulk payouts, double-entry ledger,
signed webhooks, crash recovery and reconciliation, with a merchant dashboard.
Cassandra has no multi-row transactions, so every money guarantee here is engineered explicitly
(LWT compare-and-set, idempotent upserts, outbox, sweeper). That is the point of the project.


## Run it
```bash
docker compose up -d cassandra      # ~60-90s until healthy
go run ./cmd/server                 # applies schema, serves http://localhost:8080
open http://localhost:8080          # dashboard (API key test_key_1, prefilled)
# or all in Docker: docker compose up --build
```

## 2-minute demo script
1. **Payments → "Create order & open checkout"**: pay with the 4242 card on the hosted page. It uses a session token, never your API key.
2. **"Idempotency storm ×100"**: 100 parallel requests, one payment, 99 replays, merchant credited once.
3. **"Pay + simulate crash"**: the request dies after PENDING; the sweeper finishes it in ~10s. Click the row to see the state timeline and ledger legs.
4. **Refund** a payment, then check Overview: balance and ledger agree.
5. **Payouts**: add beneficiaries, send a batch of 6. One beneficiary has a closed account, so its payout FAILS and is reversed. "Replay last batch" shows no double payout.
6. **Reconciliation**: inject balance drift → run → repair from the ledger. Then reconcile a corrupted bank file.
7. **Webhooks**: break the endpoint, create a payment, watch exponential backoff; heal it and watch delivery.

## Verified behaviour (all automated: `go test -tags integration ./test/`)
| Test | Proves |
|---|---|
| 100 parallel same-key requests | exactly 1 payment, merchant credited exactly once |
| same key, different body | rejected with 422 |
| 20 parallel payments, different keys, same order | exactly 1 succeeds, 19 get 409 |
| declined card | order released, retry succeeds |
| 10 parallel refunds | balance debited exactly once, 2 refund ledger legs |
| payout batch with a closed account | failure reversed, balance only drops by the settled payout |
| same `transfer_id` ×5 | debited once |
| 8 parallel payouts of >50% of balance | exactly 1 accepted: no overspend |
| crash after PENDING | sweeper completes it; exactly one ledger posting |
| injected drift | reconciliation detects it; repair restores it |
| webhook | delivered, signed |

### Load test (`go run ./cmd/loadtest -c 32 -d 15s`)
Single-node Cassandra in Docker on a laptop, create-order + pay (≈10 LWTs per payment):
**158 payments/s, 0 errors, p50 114 ms, p95 375 ms, p99 539 ms.** This is a laptop single-node figure, not a capacity claim;
LWTs (Paxos) dominate latency and scale with replica count.

## API (x-api-key header)
| | |
|---|---|
| `POST /v1/orders` | returns `payment_session_id` + checkout URL |
| `POST /v1/payments` | requires `Idempotency-Key`; 201 / 202 (recovering) / 200 replay / 409 / 422 |
| `GET /v1/payments[/{id}[/ledger\|/events]]`, `POST /v1/payments/{id}/refund` | |
| `POST /v1/beneficiaries`, `POST /v1/payouts` (batch ≤100, idempotent on `transfer_id`), `GET /v1/payouts` | |
| `GET /v1/reconcile`, `POST /v1/reconcile/bank-file`, `POST /v1/reconcile/repair` | |
| `GET /v1/webhooks`, `GET /v1/overview` | |

Test cards: `…4242` succeeds, `…0002` declined, amounts ending `.13` insufficient funds, payout accounts ending `0000` invalid.

See **[docs/DESIGN.md](docs/DESIGN.md)** for the design, failure analysis and trade-offs.
