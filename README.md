# Event-Driven Order Engine

[![CI](https://github.com/siddanagoudampatil/event-driven-order-engine/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/siddanagoudampatil/event-driven-order-engine/actions/workflows/ci.yml?query=branch%3Amain)

An order backend in Node.js and TypeScript that **prevents overselling inventory under concurrent requests** and runs a **payment saga over SQS** with at-least-once delivery and idempotent processing.

**Where it runs:** locally, against DynamoDB and SQS emulated by [LocalStack](https://localstack.cloud/) 4.4.0, with a **simulated payment provider**. It has not been deployed to AWS, it takes no real payments, and every result in this README comes from LocalStack. See [Known limits](#known-limits).

- **Order API:** each order is **one DynamoDB transaction**. It reserves stock with guarded updates, writes the order, writes an `ORDER_CREATED` event to a **transactional outbox** and, when the client sends an `Idempotency-Key`, claims that key. All of it commits, or none of it.
- **Outbox relay:** a separate process publishes pending events to SQS.
- **Payment worker:** a separate process that runs the saga's payment step. It claims each order (`PAYMENT_PENDING`) before charging, then moves it to `PAID`, or to `CANCELLED` with its stock released. SQS may deliver an event more than once; a repeat delivery is recognised and changes nothing, so stock moves once per order.
- **Reconciler:** a separate process that sweeps orders left stuck, for example by a dead-lettered event or a crashed worker. It cancels reservations nobody claimed within `RESERVATION_TIMEOUT_MS` (15 min), and resolves stuck payments from the payment provider's actual outcome, never on a timer alone. If the provider's outcome can't be determined, the order stays `PAYMENT_PENDING` and is logged for investigation.

In a LocalStack concurrency test, 500 concurrent single-unit orders against 100 units gave exactly 100 orders and no oversell. After the relay and worker drained, the inventory counters matched the payment outcomes exactly (see [Observed results](#observed-results-localstack-440)). This is a correctness test on one machine, not a throughput or scale benchmark.

## How an order flows

```mermaid
flowchart LR
  subgraph TX["DynamoDB transaction"]
    direction TB
    INV["Inventory<br/>reserve stock (guarded update)"]
    ORD["Orders<br/>new order: INVENTORY_RESERVED"]
    OBX["Outbox<br/>ORDER_CREATED event"]
    IDK["IdempotencyKeys<br/>claim the key (only with an Idempotency-Key header)"]
  end
  C([Client]) -->|"POST /orders"| API[Order API]
  API -->|"one TransactWriteItems:<br/>all of it commits, or none"| TX
  REL[Outbox relay] -->|"polls pending events"| OBX
  REL -->|"publishes"| Q[["SQS order-events-queue"]]
  Q -->|"delivers (at least once)"| W[Payment worker]
  W -->|"charges with key order-&lt;id&gt;"| PAY["Simulated payment provider"]
  W -->|"claims: PAYMENT_PENDING<br/>then PAID, or CANCELLED + stock released"| ORD
  Q -.->|"redrive after 5 deliveries<br/>that were never acked"| DLQ[["SQS order-events-dlq"]]
  REC[Reconciler] -->|"queries due orders on its own<br/>(sparse index ReconcileByDeadline)"| ORD
  REC -->|"PAYMENT_PENDING only:<br/>looks up or voids the attempt"| PAY
  style IDK stroke-dasharray: 5 5
```

1. **`POST /orders`** commits one DynamoDB transaction: it reserves the stock, writes the order and an `ORDER_CREATED` outbox event, and claims the idempotency key when the client sent one (dashed box).
2. **The relay** publishes pending outbox events to SQS.
3. **The payment worker** claims the order (`PAYMENT_PENDING`), charges it through the simulated provider, then moves it to `PAID`, or to `CANCELLED` with its stock released.
4. **Undeliverable events:** a message received 5 times without being acknowledged is moved to the DLQ by SQS. That changes no order and no stock.
5. **The reconciler** doesn't read SQS. It queries Orders for orders past their deadline:
   - it cancels expired reservations and releases their stock;
   - for a `PAYMENT_PENDING` order, it asks the provider what happened before acting.

The [Architecture](#architecture) diagram below adds the relay's index, the lifecycle queue and the process names.

---

## Guarantees and evidence

Each guarantee is checked by an automated test against LocalStack 4.4.0, unless the row says unit test. "Single inventory effect" means the order's stock moves once in total, however many deliveries or cancellation attempts compete for it.

| Guarantee | Test file | What the test checks |
|---|---|---|
| **No oversell** | [`test/integration/concurrency.test.ts`](test/integration/concurrency.test.ts) | 500 concurrent `POST /orders` for 1 unit each, against 100 in stock, through the real HTTP API on LocalStack: exactly 100 × `201` and 400 × `409 INSUFFICIENT_STOCK`, no other status; final counters `stock=100, reserved=100, available=0` (consistent read); one outbox record per created order. |
| **Idempotent POSTs** | [`test/integration/idempotency.test.ts`](test/integration/idempotency.test.ts) | 50 concurrent POSTs with the same key and body, and 1 unit in stock: one `201` and 49 × `200` with the same `orderId`, one reservation, one event. The same key with a different body: `422`, nothing reserved. An equivalent body (reordered or split lines) replays the original order. |
| **At-least-once delivery, single inventory effect** | [`test/integration/saga.test.ts`](test/integration/saga.test.ts) | A declined order's event delivered twice, then a third time: one `cancelled` outcome, the stock of both products returned once, one `ProcessedEvents` record. |
| | [`test/integration/relay.test.ts`](test/integration/relay.test.ts) | The relay crashes after sending and before clearing: the event is re-sent with the same `eventId` and the worker applies it once. |
| | [`test/integration/sagaConcurrency.test.ts`](test/integration/sagaConcurrency.test.ts) | 500 requests for 100 units, then relay and worker: `reserved` = paid orders, `available` = cancelled orders, 100 payment effects. Every `ORDER_CREATED` delivered again: 100 × `duplicate`, no counter moves. |
| **Single inventory effect under competing cancellations** | [`test/integration/reconciliation.test.ts`](test/integration/reconciliation.test.ts) | A worker whose clock is past the deadline cancels the reservation itself, and a later reconciler pass cancels nothing more: stock returned once, one `ORDER_CANCELLED` event. In the 100-order race, the worker's declines and the reconciler's expiries compete: final `reserved` = paid and `available` = cancelled. |
| **DLQ handling** | [`test/integration/saga.test.ts`](test/integration/saga.test.ts) | Poison messages reach the DLQ after 5 receives, and the redrive changes no order state or stock. An oversized payload takes the same path. |
| | [`test/integration/reconciliation.test.ts`](test/integration/reconciliation.test.ts) | An order whose event dead-letters (DLQ depth checked first) is cancelled by the reconciler at its deadline, not 1 ms before, with its stock restored. |
| **Worker/reconciler race** | [`test/integration/reconciliation.test.ts`](test/integration/reconciliation.test.ts) | Worker first: a claimed order is not cancelled by the reservation deadline. Reconciler first: the late worker message is acked as `stale`, with no charge and no state change. 100 orders with the worker's clock just before each deadline and the reconciler's just after, both running at once: every order ends `PAID` or `CANCELLED`, one `ORDER_CANCELLED` per cancellation, no approved charge on a cancelled order. Two more passes change nothing. |
| **Crash after `IN_FLIGHT`** | [`test/integration/reconciliation.test.ts`](test/integration/reconciliation.test.ts) | The provider records the attempt as `IN_FLIGHT` and the worker never finishes. A fresh attempt is left alone. A stale one is voided, and the order is cancelled with its stock released. A worker paused across the void then resumes: it can neither charge nor release stock again. |
| **Unknown payment outcome stays pending** | [`test/unit/reconciler.test.ts`](test/unit/reconciler.test.ts) (unit) | When the provider gives no answer, the order is left `PAYMENT_PENDING` and only rescheduled: nothing is paid or cancelled. |
| **Reconciler keeps making progress** | [`test/integration/reconciliation.test.ts`](test/integration/reconciliation.test.ts), [`test/unit/reconciler.test.ts`](test/unit/reconciler.test.ts) | A full page of orders that keep failing doesn't block newer due orders in the same shard, and every pass is followed by the configured wait. |

The fuller per-feature list is in [What's implemented / How it's verified](#whats-implemented--how-its-verified).

**Current test count (local).** **293 tests: 255 unit, 38 integration; 293 passed, 0 skipped, 0 failed.**
- **Commit:** `25d9c10`. That is 288 from main plus 5 unit tests for the load-test script's guards and summaries.
- **Environment:** a fresh clone on macOS, with no `dist/`. Node 24.24.0 and npm 11.21.3, against an isolated LocalStack 4.4.0 container with `REQUIRE_LOCALSTACK=1`, so an unreachable LocalStack fails the run instead of skipping it.
- **Other checks:** `npm ci` and `npm audit --audit-level=high` reported 0 vulnerabilities; typecheck, build and `npm run check:imports` passed.
- **Coverage:** the coverage run repeated the full suite with the same result: 293 passed, 0 skipped.

**Hosted CI**, separately: GitHub Actions runs the same suite on Ubuntu with Node 20.19.0 and Node 24.x, against its own LocalStack 4.4.0. For main at `bc66378`, [run 49584734785](https://github.com/siddanagoudampatil/event-driven-order-engine/actions/runs/49584734785) passed both jobs with 288 tests each (250 unit, 38 integration), 0 skipped.

## Measurements (on LocalStack, local laptop)

These numbers reflect LocalStack running in Docker on one laptop. They are not AWS capacity and don't predict how DynamoDB or SQS would perform. They were measured at commit `25d9c10`, with a clean working tree.

**Environment:**
- **Machine:** Apple M5, 10 cores, 16 GiB RAM.
- **Software:** macOS 27.2.1 (Darwin 27.2.0), Node v24.24.0, LocalStack 4.4.0 (`localstack/localstack:4.4.0`).
- **Docker:** 29.8.2. The engine has 10 CPUs and 8 GiB; no CPU or memory limit was set on the LocalStack container.

### Coverage

`npm run coverage` runs the full suite (unit and integration together: 293 passed, 0 skipped) with V8 coverage.

**Scope:**
- **Overall** means `src/` + `scripts/`. Every eligible file counts, including the 7 files no test loads; they count as 0%.
- **Excluded:** `test/`, build output and dependencies.
- **No thresholds:** coverage is reported, not enforced in CI.

| Scope | Files | Lines | Branches | Functions | Statements |
|---|---:|---|---|---|---|
| Overall (`src/` + `scripts/`) | 36 | 72.85% (998/1370) | 68.11% (598/878) | 69.70% (230/330) | 70.94% (1106/1559) |
| `src/` only | 29 | 86.30% (869/1007) | 80.00% (504/630) | 83.88% (203/242) | 84.53% (956/1131) |

**Files with no covered line:**
- `src/server.ts` and `src/bin/relay.ts`, `src/bin/worker.ts`, `src/bin/reconciler.ts`. These are the process entry points; tests build the same objects directly.
- `scripts/seed.ts`, `scripts/coverageSummary.ts` and `scripts/ci/check-vitest-report.mjs`.

`scripts/loadtest.ts` is 25% covered: only its guards and summaries are unit-tested. Per-file numbers are in [`measurements/coverage-summary-25d9c10.json`](measurements/coverage-summary-25d9c10.json).

### Load: POST /orders with inventory reservation and outbox write

`npm run build && npm run loadtest` ([`scripts/loadtest.ts`](scripts/loadtest.ts)) measures order creation alone. Each request is one DynamoDB transaction that reserves stock and writes the order and its outbox event, plus the idempotency key. The relay, worker and reconciler are not running.

**Setup:**
- **Instance:** the script starts its own LocalStack 4.4.0 container on a loopback port and the built API (`node dist/server.js`, `LOG_LEVEL=warn`).
- **Refusals:** it refuses port 4566, the default endpoint, non-loopback hosts, busy ports and an existing container. It removes only what it started, also on failure or Ctrl-C.
- **Payload:** `{"customerId":"loadtest","items":[{"productId":"<run's product>","quantity":1}]}`, with a fresh `Idempotency-Key` on every request, warm-up included.
- **Stock:** each run orders 1 unit of its own newly seeded product, with stock 10,000,000. Nothing can return `409`.
- **Data between runs:** the tables are shared within the instance, so the orders from the warm-up and earlier runs stay. Runs don't start from empty tables.
- **Load:** autocannon, 50 connections, 1 request per connection at a time. A 10 s warm-up comes first (1,938 × `201`, no errors), then 3 runs of 30 s.

| Run | Total responses | `201` | Other statuses | Timeouts | Connection errors | Successful req/s | p50 latency | p99 latency |
|---|---:|---:|---|---:|---:|---:|---:|---:|
| 1 | 5,517 | 5,517 | none | 0 | 0 | 183.7 | 270 ms | 343 ms |
| 2 | 5,604 | 5,604 | none | 0 | 0 | 186.6 | 265 ms | 385 ms |
| 3 | 5,472 | 5,472 | none | 0 | 0 | 182.2 | 270 ms | 406 ms |
| **Median** | **5,517** | | | | | **183.7** | **270 ms** | **385 ms** |

How to read the table:
- **Median row:** all 3 runs were clean (every response `201`, no timeouts or errors), so all 3 count. Each median is taken over the three run-level values; the p99 median is the median of the three runs' p99s, not a p99 over all requests.
- **In-flight requests:** each run reserved 4 to 6 more units than the `201`s it counted (5,523, 5,608 and 5,476). autocannon stops counting at 30 s, while requests still in flight commit.
- **What limits it:** with 50 connections and about 270 ms per request, throughput is about 50 / 0.27 s ≈ 185 req/s. Latency is dominated by LocalStack's transaction handling, so this measures the emulator more than the API.

**Fixed-stock check** (separate, same instance):
- **Setup:** 500 attempts at 50 connections for a product with stock 100.
- **Responses:** 100 × `201` and 400 × `409 INSUFFICIENT_STOCK`, with each 409 naming that product. Nothing else, and no timeouts or connection errors.
- **Final counters:** `stock=100, reserved=100, available=0`, so there was no oversell.

Raw autocannon results, warm-up included, are in [`measurements/loadtest-25d9c10.json`](measurements/loadtest-25d9c10.json).

**To reproduce:**

```bash
npm ci
npm run build
npm run loadtest                     # starts and removes its own LocalStack on 127.0.0.1:4599, API on 3999
                                     # (LOADTEST_LOCALSTACK_PORT, LOADTEST_API_PORT, LOADTEST_OUT override)

docker run -d --name oe_cov_localstack -p 127.0.0.1:4584:4566 -e SERVICES=sqs,dynamodb -e AWS_DEFAULT_REGION=us-east-1 \
  -v "$PWD/scripts/localstack-init.sh:/etc/localstack/init/ready.d/localstack-init.sh:ro" localstack/localstack:4.4.0
scripts/ci/wait-for-localstack.sh oe_cov_localstack http://localhost:4584
AWS_ENDPOINT=http://localhost:4584 REQUIRE_LOCALSTACK=1 npm run coverage
docker rm -f oe_cov_localstack
```

## Known limits

- **LocalStack only.** Verification was against LocalStack 4.4.0, which emulates DynamoDB and SQS.
  - The repository has no verified AWS deployment and no infrastructure as code. Setting `AWS_ENDPOINT=aws` points the clients at real AWS, but no run there is recorded.
  - LocalStack never produced a real DynamoDB transaction conflict, so conflict retries are covered by unit tests only.
  - The 500-request results come from one LocalStack container on one machine. They show correctness under concurrency, not throughput or scale. The load numbers in [Measurements](#measurements-on-localstack-local-laptop) are LocalStack numbers, not AWS capacity. On a LocalStack limited to 0.5 CPU, those tests fail with `503`s (see [Connection timeout under load](#connection-timeout-under-load)).
- **Simulated payment provider.** There is no live payment integration.
  - `SimulatedPaymentGateway` approves or declines by rule (a `decline-` customer prefix, or an amount limit).
  - Its `PaymentAttempts` table stands in for a provider's own records.
  - Payment recovery relies on the provider honouring idempotency keys, reporting in-flight attempts, and voiding an attempt so it can never charge. A real provider would have to offer equivalents.
  - An order whose payment outcome can't be determined stays `PAYMENT_PENDING` until someone investigates.
- **The shard count is fixed once orders exist.** Orders keep the `reconcileShard` they were written with, so changing `RECONCILE_SHARDS` later can strand them; the backfill can't move them. See [Reservation timeouts and reconciliation](#reservation-timeouts-and-reconciliation).
- **Deploy order.** Upgrade the workers to Milestone 3 before you enable the reconciler. A Milestone 2 worker charges without claiming the order first, so a reconciler running beside it could cancel an order whose charge is in flight. The full order is in [Reservation timeouts and reconciliation](#reservation-timeouts-and-reconciliation).
- **Checked by hand, or not at all:**
  - graceful shutdown (SIGINT/SIGTERM) was checked by hand only;
  - two reconcilers running at once are not tested.

---

## Architecture

```mermaid
flowchart LR
  C[Client] -->|POST /orders<br/>Idempotency-Key| API[Order API<br/>npm run dev]
  API -->|"one TransactWriteItems<br/>reserve stock (guarded) + order + outbox event (+ key)"| DDB[(DynamoDB<br/>Inventory · Orders · Outbox · IdempotencyKeys)]
  R[Outbox relay<br/>npm run relay] -->|query sparse index PendingByShard| DDB
  R -->|SendMessageBatch ≤ 10| Q[[SQS order-events-queue]]
  R -->|clear pending flag<br/>for accepted entries only| DDB
  Q -->|long poll| W[Payment worker<br/>npm run worker]
  W -->|charge, key order-&lt;id&gt;| PG[PaymentGateway<br/>simulated]
  W -->|"approved: one tx → PAID<br/>declined: one tx → CANCELLED + release stock<br/>+ ProcessedEvents(eventId)"| DDB
  Q -.->|after 5 receives<br/>RedrivePolicy| DLQ[[SQS order-events-dlq]]
  REC[Reconciler<br/>npm run reconciler] -->|query sparse index ReconcileByDeadline<br/>then conditional writes| DDB
  REC -->|lookup / void, same key| PG
  R -->|ORDER_CANCELLED| LQ[[SQS order-lifecycle-events]]
```

### Order state machine

```
     POST /orders (one transaction)
               │
               ▼
     INVENTORY_RESERVED ── worker claims, before the deadline ──▶ PAYMENT_PENDING ── approved ──▶ PAID
               │                                                       │            (stock stays reserved)
               │ deadline passed, never claimed                        │ declined, or the provider
               │ (reconciler or worker)                                │ voided an attempt that can no longer charge
               ▼                                                       ▼
     CANCELLED (RESERVATION_EXPIRED)                         CANCELLED (PAYMENT_DECLINED, PAYMENT_VOIDED, ...)
     stock released once + ORDER_CANCELLED                   stock released once + ORDER_CANCELLED
```

| Transition | Owner | Condition on the Orders item |
|---|---|---|
| (new) → `INVENTORY_RESERVED` | API | `attribute_not_exists(orderId)` |
| `INVENTORY_RESERVED` → `PAYMENT_PENDING` | worker | `#s = :reserved AND (attribute_not_exists(reservationExpiresAt) OR reservationExpiresAt > :now)` |
| `INVENTORY_RESERVED` → `CANCELLED` | reconciler, or the worker when its claim is refused | `#s = :reserved AND reservationExpiresAt <= :now` |
| `PAYMENT_PENDING` → `PAID` | worker (charge approved) or reconciler (provider says approved) | `#s = :pending` |
| `PAYMENT_PENDING` → `CANCELLED` | worker (declined) or reconciler (declined, or a confirmed void) | `#s = :pending` |

Everything else is forbidden, including the old direct `INVENTORY_RESERVED → PAID` and any move out of `CANCELLED` ([`src/domain/orderLifecycle.ts`](src/domain/orderLifecycle.ts), tested pair by pair). Because every transition conditions on the current status, exactly one of two racing writers wins and the loser writes nothing. Stock is released only by the transitions into `CANCELLED`, in the same transaction as the status change, so it is released at most once. `GET /orders/:id` shows the current status, plus `paidAt`/`paymentReference` or `cancelledAt`/`cancelReason`; the reconciliation fields (`reservationExpiresAt`, `reconcileShard`, `reconcileAt`, `paymentClaimedAt`) stay internal.

---

## What's implemented / How it's verified

| Behavior | How it's verified |
|---|---|
| **No oversell under contention**: 500 concurrent `POST /orders` for 1 unit against 100 in stock give exactly 100 × `201` and 400 × `409 INSUFFICIENT_STOCK` (`productId: FLASH-001`), with no other responses. Final counters are `stock=100, reserved=100, available=0`. Each `201` order has exactly one outbox record. | [`concurrency.test.ts`](test/integration/concurrency.test.ts) (real HTTP API + LocalStack) |
| **Atomic creation**: a cancelled transaction (for example, an `orderId` collision) rolls back every reservation. An ambiguous outcome is resolved with a consistent read, and stock is never released on the API path. | [`orders.test.ts`](test/integration/orders.test.ts), [`orderService.test.ts`](test/unit/orderService.test.ts) |
| **Transaction mapping**: action counts and conditions, the 97-product limit (exactly 100 actions), bounded jittered retries that resend the identical request, and per-action cancellation mapping. Only a failed reserve condition yields `409`. Conflicts, throttling and unexplained cancellations never do. An exhausted retry budget yields `503`. | [`orderCreation.test.ts`](test/unit/orderCreation.test.ts) |
| **Idempotency keys**: 50 concurrent requests with the same key and body, and only **one** unit in stock, give one `201` and 49 × `200` with the same `orderId`, plus one reservation and one event. Same key with a different body gives `422`. Equivalent bodies replay. A key can be reused after its logical expiry, before TTL runs. | [`idempotency.test.ts`](test/integration/idempotency.test.ts), [`app.test.ts`](test/unit/app.test.ts) |
| **Relay**: every pending record reaches SQS (paginated query, batches ≤ 10). With mixed success, only accepted entries are cleared. A crash after send and before clear re-sends the same `eventId`, and the worker applies it once. | [`relay.test.ts`](test/integration/relay.test.ts), [`relayWorker.test.ts`](test/unit/relayWorker.test.ts) |
| **Saga**: approved → `PAID` with stock still reserved. Declined → `CANCELLED`, with stock returned exactly once under double and triple delivery. Orders over the amount limit are declined. | [`saga.test.ts`](test/integration/saga.test.ts), [`saga.test.ts` (unit)](test/unit/saga.test.ts) |
| **Retries and DLQ**: a `flaky-` payment fails on the first delivery and succeeds on redelivery. The retry is handled by a fresh worker and gateway object inside the same test process, which simulates a restart; it is not a separate OS process. "Payment succeeded, saga write didn't commit" retries with the same payment key: one charge, one transition. Poison messages reach the DLQ after 5 receives without changing order state or stock. | [`saga.test.ts`](test/integration/saga.test.ts) |
| **Concurrency + saga**: 500 requests for 100 units, then relay + worker with a decline subset. Exact paid/cancelled counts; `reserved = paid`, `available = cancelled`. Re-delivering every event changes nothing. | [`sagaConcurrency.test.ts`](test/integration/sagaConcurrency.test.ts) |
| **Reservation timeouts and reconciliation** (`RESERVATION_TIMEOUT_MS=2000`, injected clocks, no sleeping until a deadline):<ul><li>an order whose event dead-letters (DLQ depth checked first) is cancelled at its deadline, not 1 ms before, with stock restored and one `ORDER_CANCELLED` on the lifecycle queue;</li><li>both sides of the worker/reconciler race;</li><li>redelivery of a `PAYMENT_PENDING` order resumes with the original payment key;</li><li>a crash after the provider recorded `IN_FLIGHT`: a fresh attempt is left alone, a stale one is voided and cancelled, and a paused worker that resumes after the void neither charges nor releases stock;</li><li>stuck payments resolve to approved, declined or voided;</li><li>100 orders raced near expiry;</li><li>a second reconciler pass changes nothing;</li><li>the backfill.</li></ul> | [`reconciliation.test.ts`](test/integration/reconciliation.test.ts), [`reconciler.test.ts`](test/unit/reconciler.test.ts), [`orderLifecycle.test.ts`](test/unit/orderLifecycle.test.ts), [`orderTransitions.test.ts`](test/unit/orderTransitions.test.ts), [`workerClaim.test.ts`](test/unit/workerClaim.test.ts), [`paymentRecovery.test.ts`](test/unit/paymentRecovery.test.ts) |
| **Input and HTTP behaviour**: strict input (client-sent prices, status and ids → `400`), a malformed `Idempotency-Key` → `400`, sanitized `500`, `503` with `Retry-After` | [`schemas.test.ts`](test/unit/schemas.test.ts), [`app.test.ts`](test/unit/app.test.ts) |
| **Configuration**: dummy credentials only for LocalStack, real-AWS opt-in, the long poll must fit inside the SQS request timeout | [`config.test.ts`](test/unit/config.test.ts) |

### Observed results (LocalStack 4.4.0)

**Milestone 3 fresh-clone run (284 tests), at commit `686f5f7`.** The branch was cloned fresh twice and tested against an isolated LocalStack started with the new init hook:
- **Node 24.24.0** (host) and **Node 20.19.0** (container), each from its own clone with no `dist/`.
- On both, `npm ci` (0 vulnerabilities), typecheck and `npm run check:imports` passed.
- On both, **284 tests passed: 247 unit, 37 integration, 0 skipped.**
- The CI readiness script confirmed 6 tables ACTIVE, `ReconcileByDeadline` ACTIVE and 3 queues.
- The existing guarantees held on both:

  | | Node 24.24.0 | Node 20.19.0 |
  |---|---|---|
  | 500-request test | 100 × `201`, 400 × `409`, final 100/100/0, one outbox record per order | same |
  | Idempotency race | 1 × `201`, 49 × `200` | same |
  | Saga burst | PAID 74, CANCELLED 26 | PAID 76, CANCELLED 24 |

- **The 100-order reconciliation race.** The worker's clock was set just before every reservation deadline and the reconciler's just after, and both ran at once:

  | | Node 24.24.0 | Node 20.19.0 |
  |---|---|---|
  | PAID | 10 | 11 |
  | CANCELLED | 90 (87 `RESERVATION_EXPIRED`, 3 `PAYMENT_DECLINED`) | 89 (85 `RESERVATION_EXPIRED`, 4 `PAYMENT_DECLINED`) |
  | Writes that lost a race, as counted by the reconciler | 7 | 8 |
  | Final counters | `reserved=10`, `available=90` | `reserved=11`, `available=89` |

  The split varies by run; the test asserts the invariants, not the split. Every order ended `PAID` or `CANCELLED`, the counters matched the outcomes, there was one `ORDER_CANCELLED` per cancelled order, and no cancelled order had an approved charge.
- **Process smoke test (Node 24.24.0, by hand, `RESERVATION_TIMEOUT_MS=3000`):**
  - From source, with the API, relay and `npm run reconciler` running and no worker, an order went from `INVENTORY_RESERVED` to `CANCELLED (RESERVATION_EXPIRED)` within 7 s. With the worker started, the next order reached `PAID`.
  - SIGTERM stopped the reconciler after its in-flight pass.
  - The build emits `dist/bin/reconciler.js`. With plain `node`, the built API and reconciler cancelled an expired order the same way.
- **Init hook on an older environment:** run against an environment set up by main's earlier hook, it added the index to the existing Orders table and kept its data. A second run changed nothing.

Two earlier runs are also recorded here. They are different runs of different test counts:

1. **Historical fresh-clone run (145 tests), at commit `249202d`**, before the Zod 4 and Vitest 4 upgrades. Its details follow.
2. **Fresh-clone run of the upgraded branch (161 tests), at commit `f405106`**, after the Zod 4 and Vitest 4 commits. See [Fresh-clone verification of the upgraded branch](#fresh-clone-verification-of-the-upgraded-branch).

**Fresh-clone verification (historical, 145 tests).** The branch was cloned fresh at commit `249202d` and checked against an [isolated LocalStack instance](#isolated-localstack-for-verification):
- `npm ci`, `npm run typecheck`, `npm run build` and `npm test` all passed. **145 tests passed: 122 unit, 23 integration, 0 skipped.**
- The init hook provisioned every table and queue on first start.
- Running the hook a second time against the same instance exited 0 and skipped every existing resource. A before/after snapshot (tables, keys, GSI, TTL, queue attributes and the RedrivePolicy) was identical.

Output of that run:

```
Concurrency test: 500 concurrent POST /orders for FLASH-001 (stock 100) in 1484 ms
  peak simultaneous in-flight requests at the server: 500
  HTTP 201: 100
  HTTP 409: 400                       (every 409 body: {"error":"INSUFFICIENT_STOCK","productId":"FLASH-001"})
  409 evidence: condition-image=400
  distinct 201 orderIds: 100; stored orders (consistent read): 100
  outbox records: 100 (orders with exactly one: 100)
  final FLASH-001 (consistent read): stock=100 reserved=100 available=0

Idempotency race: 50 same-key POSTs, stock 1 -> 201 x 1, 200 x 49; distinct orderIds 1; peak in-flight 50

Saga burst: 100 orders (26 decline- customers) -> PAID 74, CANCELLED 26; relay+worker 3369 ms;
  outcomes {"paid":74,"cancelled":26}; final FLASH-001 stock=100 reserved=74 available=26
  (then all 100 events re-delivered: 100 x duplicate, counters unchanged)
```

**Timings.** The durations above (for example, 1484 ms for the burst) come from single runs on one laptop against LocalStack. They are not throughput benchmarks.

**Saga burst.** The initial burst is fixed and asserted: 100 × `201` and 400 × `409`. Every fourth request uses a `decline-` customer, but which 100 of the 500 requests win the reservation race varies from run to run, so the PAID/CANCELLED split varies too. The 74/26 above is one observed run; its final counters (`stock=100`, `reserved=74`, `available=26`) match the 74 paid and 26 cancelled orders. The test asserts that the counters match whatever split the stored orders show, not a fixed split.

**Poison messages.** 3 invalid messages were received 15 times in total (5 each) and then appeared in the DLQ.

**Checked by hand** against the same isolated instance, following [Getting started](#getting-started):
- `npm run dev`, `npm run relay` and `npm run worker` ran as separate processes.
- A keyed POST returned `201`; the same POST again returned `200` with the same `orderId`; the same key with a different body returned `422`.
- The order reached `PAID`; a `decline-1` order reached `CANCELLED` (`PAYMENT_DECLINED`). FLASH-001 ended at 100/2/98.
- SIGTERM stopped the relay and worker after their in-flight work (`relay stopped`, `worker stopped`). This was a single manual check, not an automated test.

Milestone 1 was verified the same way from a fresh clone of commit `655f73e` (92 tests).

#### Fresh-clone verification of the upgraded branch

After the Zod 4 upgrade (which added 16 regression tests) and the Vitest 4 upgrade, the suite has **161 tests: 136 unit, 25 integration**. Fresh clones of commit `f405106` were checked against an [isolated LocalStack 4.4.0 instance](#isolated-localstack-for-verification) on two Node versions:
- **Node 24.24.0** (macOS).
- **Node 20.19.0**, the lowest supported version, in a `node:20.19.0-bookworm-slim` container. It used a second fresh clone and reached the same isolated instance over a private Docker network.

On both versions, `npm ci`, `npm run typecheck`, `npm run build` and `npm test` passed: **161 passed (136 unit, 25 integration), 0 skipped.** `npm audit` reported **0 vulnerabilities**, including development dependencies.

Both runs reproduced the guarantees above:
- 100 × `201` and 400 × `409` naming FLASH-001; `condition-image=400`; final `stock=100, reserved=100, available=0`; exactly one outbox record per order;
- the idempotency race: 1 × `201`, 49 × `200`, one `orderId`;
- the duplicate-delivery and DLQ tests, including the oversized-payload DLQ test, passing.

The saga burst split 75 PAID / 25 CANCELLED in both runs, with counters 100/75/25. As noted above, the split varies from run to run.

The same instance also passed the setup and manual checks again:
- **Init hook:** it provisioned every table and queue on first start. A second run exited 0, skipped all 8 existing resources and left the before/after snapshot identical.
- **Manual walkthrough** (on Node 24.24.0, following [Getting started](#getting-started)): a keyed POST returned `201`, a repeat returned `200` with the same `orderId`, and the same key with a different body returned `422`. An empty `items` array returned `400` with one issue. The order reached `PAID`, and a `decline-1` order reached `CANCELLED` (`PAYMENT_DECLINED`). FLASH-001 ended at 100/2/98.
- **SIGTERM** stopped the relay and worker after their in-flight work (`relay stopped`, `worker stopped`). The worker first finished its current long poll. This was a single manual check, not an automated test.

### What is and isn't verified

- **Automated against LocalStack** (`npm test`):
  - the 500-request stock test and the 50-request idempotency race;
  - the relay: pagination, partial batch failure, and a crash between send and clear (the partial failure and the crash are injected by the test);
  - the saga: end to end, declines with repeated delivery, the `flaky-` retry, and "payment succeeded, saga write didn't commit" (the saga write is made to fail once by a test wrapper);
  - the DLQ after 5 receives;
  - the 500-request saga burst with full redelivery.
- **Unit tests only:**
  - retries on `TransactionConflict`, transaction-in-progress and throttling, and the `503` when the budget runs out. **Real DynamoDB transaction conflicts were not reproduced**: LocalStack 4.4.0 never produced one, even with 60 concurrent transactions on one item;
  - the worker's handling of an ambiguous saga write.
- **Automated against LocalStack, reconciliation:** every scenario in the reconciliation row above, with the worker, the reconciler and the simulated provider in one test process. The worker and reconciler use separate provider instances over the shared `PaymentAttempts` table, as the two processes do.
- **Manual only:**
  - SIGINT/SIGTERM graceful shutdown of the relay, worker and reconciler;
  - the reconciler running as its own process (see the smoke test above).
- **Not tested:** two reconciler processes running at once. Every write is conditional, so this should be safe, but no test runs it.
- **Load limit:** see [Connection timeout under load](#connection-timeout-under-load). On a severely CPU-starved LocalStack, the 500-request tests can still fail.
- **Not tested:** the visibility heartbeat that extends a message's visibility during slow processing.
- **Not verified:**
  - A real payment provider's guarantees. `SimulatedPaymentGateway` records attempts in the `PaymentAttempts` table, which stands in for the provider's own database. Recovery relies on the provider honouring idempotency keys, reporting in-flight attempts, and voiding an attempt so it can never charge. A real integration must confirm the provider offers equivalents.
  - Behaviour on real AWS: nothing has been deployed or run there.

#### Connection timeout under load

The DynamoDB clients keep the AWS SDK's default pool: keep-alive, 50 sockets per client. The SDK (`@smithy/node-http-handler`) starts its connection timer when a request is issued, before a socket is free. So in a 500-request burst, the time queued for a socket counts as "connecting".

**What went wrong.** With the old fixed 3 s limit, one hosted CI run (Node 24.x, a 4.5 s burst) returned 32 × `500` from the price lookup.

**What changed.**
- The limit is now `DYNAMODB_CONNECTION_TIMEOUT_MS`, default 10 s.
- When the price lookup still can't connect in time, the read was never sent and nothing was written. The API returns `503` with `Retry-After` instead of `500`.

**Measured locally** (LocalStack 4.4.0 limited with `docker --cpus`, Node 24.24.0, both 500-request tests):

| LocalStack CPU | Connection timeout | Burst | Result |
|---|---|---|---|
| unlimited | 10 s | 1.4–1.6 s | 2/2 runs: 100 × `201`, 400 × `409` |
| 1 | 10 s | 2.3–2.9 s | 2/2 runs: 100 × `201`, 400 × `409` |
| 0.5 | 3 s (old) | 10–14 s | failed: 321–400 × `500` |
| 0.5 | 10 s | 15–17 s | failed: some requests got `503` (212 in the concurrency test, 120 and 272 in the saga test); no `500` |
| 0.5 | 30 s | 14 s | 1 run (concurrency test only): 100 × `201`, 400 × `409` |

**Limitation.** At 0.5 CPU the default 10 s is not enough, and the 500-request tests fail with `503`s. They still assert exactly 100 × `201` and 400 × `409`. Raising the pool to 500 sockets was worse: the throttled LocalStack dropped connections (`socket hang up`), which surfaces as ambiguous writes. CI uses the default 10 s; a hosted run with the old 3 s needed 4.5 s.

**Not changed:**
- `DYNAMODB_REQUEST_TIMEOUT_MS`. In this SDK version, `requestTimeout` only logs a warning unless `throwOnRequestTimeout` is set, so a hung call is not aborted. This is a known follow-up.
- Write-failure classification and the handling of ambiguous outcomes.

Integration tests create uniquely named tables and queues per test file and delete them afterwards, so they don't touch the resources `npm run seed` uses. If LocalStack is **unreachable**, the integration suite is skipped with a banner; with `REQUIRE_LOCALSTACK=1` (as in [CI](#continuous-integration)) that is a failure instead. If it is reachable and anything fails, the run fails.

---

## How the no-oversell design works

Each inventory item stores `stock` (units owned; only the seed writes it), `available`, `reserved` and `priceCents`.

**Invariant:** `available + reserved = stock`, `available >= 0`, `reserved >= 0`.

A reservation is a guarded update, one per distinct product, inside the order's transaction:

```
UpdateExpression:    SET reserved = reserved + :q, available = available - :q
ConditionExpression: attribute_exists(productId) AND available >= :q
```

DynamoDB evaluates the condition and applies the update atomically, so no other write can land between "is there enough?" and "take it". Each update moves `:q` from one counter to the other, so the sum stays equal to `stock`, and the guard keeps `available` from going negative. A release (payment declined) is the mirror image, guarded by `reserved >= :q`.

**When a request gets `409`.** Only when the transaction is cancelled with `ConditionalCheckFailed` on a *reserve action*, and that product's item image (`ReturnValuesOnConditionCheckFailure: ALL_OLD`) shows `available < :q`. Cancellation reasons are mapped by action index, so a failed idempotency, order or outbox condition is never mistaken for a stock failure. If no image comes back, a strongly consistent read rules out the other clauses:
- a missing item is `404`;
- a malformed item is `500`;
- a well-formed item means the stock clause failed.

The read's *current* stock is never used as evidence. This fallback assumes inventory records are not deleted or reseeded while orders are being served, which is why `npm run seed` runs before traffic. LocalStack returned the image every time in the observed runs.

**How the test makes 500 requests truly concurrent.** On macOS, a burst of 500 connections overflows the accept queue (`kern.ipc.somaxconn = 128`). The test therefore pre-opens its connections in batches, waits until the server has accepted them, and then writes all 500 requests at once over raw HTTP/1.1. The server's measured peak of in-flight requests was 500.

---

## Order creation: one transaction

| Action | Condition |
|---|---|
| `Update Inventory` × each distinct product: `available -= q`, `reserved += q` | `attribute_exists(productId) AND available >= :q` |
| `Put Orders`, status `INVENTORY_RESERVED` | `attribute_not_exists(orderId)` |
| `Put Outbox` `ORDER_CREATED`, with `pendingShard` | `attribute_not_exists(eventId)` |
| `Put IdempotencyKeys` (only with a key) | `attribute_not_exists(keyHash) OR expiresAtEpochSeconds <= :cutoff` |

Every identifier and value is fixed before the first send: `orderId`, `eventId`, timestamps, key expiry, claim cutoff and `ClientRequestToken`.

| Situation | What the service does |
|---|---|
| `TransactionConflict`, `TransactionInProgress`, throttling | Retries the **identical** request (same token and parameters) with full-jitter exponential backoff, up to `TX_MAX_ATTEMPTS` (8). When the budget runs out: `503` with `Retry-After`, cause logged. |
| Reserve condition failed, stock confirmed | `409 INSUFFICIENT_STOCK`. With an idempotency key, the service first checks whether a concurrent request with the same key won. |
| Idempotency condition failed | Reads the winning record: same body → `200` with the winner's order; different body → `422` |
| Outcome unknown (timeout, connection reset, 5xx, unclassified error) | Strongly consistent read of the order. If it exists with identical creation fields → `201`. Otherwise checks the winning idempotency record. If still unknown → `500`, logged with `reconcile: true` and the `ClientRequestToken`. Nothing is released, and the attempt is never rebuilt with new identifiers. |

Because nothing partial can commit, milestone 1's release-on-failure compensation was removed from the API path. The *stranded stock* case (a reservation without an order) can no longer occur. An unknown outcome means the whole order, its reservation and its event either all exist or none do.

---

## Idempotency keys

- Send `Idempotency-Key: <key>` on `POST /orders`. The key must be 8–128 characters from `[A-Za-z0-9._:-]`, such as a UUID; anything else gets `400 INVALID_IDEMPOTENCY_KEY`. Keys are global, not scoped per customer, so use random keys.
- The table stores `SHA-256(key)`, never the raw key. Logs carry only a hash prefix.
- The request fingerprint is a SHA-256 of the canonicalized **validated** input:
  - `customerId`;
  - lines aggregated by `productId` and sorted;
  - no server fields.

  Reordering lines or splitting a quantity across lines gives the same fingerprint.

| Request | Response |
|---|---|
| First use of a key | `201` with the new order |
| Same key, same fingerprint, key active | `200` with the **original** `orderId` and the order's **current** representation (for example, already `PAID`). Header `Idempotent-Replayed: true`. Nothing is reserved. |
| Same key, different fingerprint, key active | `422 IDEMPOTENCY_KEY_REUSED` |
| Same key after it expires | Treated as a new key |

`expiresAt` / `expiresAtEpochSeconds` (24 h, `IDEMPOTENCY_TTL_HOURS`) is the deadline the application enforces. A key can be claimed only if it is absent or its deadline is at or before the attempt's fixed cutoff. DynamoDB TTL on `expiresAtEpochSeconds` only cleans up afterwards: TTL deletion can lag by hours, and correctness doesn't depend on it.

---

## Events: outbox, relay and delivery guarantees

**Message format** (SQS body, JSON):

```json
{ "eventId": "<uuid>", "eventType": "ORDER_CREATED", "orderId": "<uuid>", "occurredAt": "<ISO-8601>",
  "schemaVersion": 1, "payload": { "orderId": "...", "customerId": "...", "totalAmountCents": 3998, "items": [ ... ] } }
```

**Relay** (`npm run relay`, [`src/relay/outboxRelay.ts`](src/relay/outboxRelay.ts)):
- A pending outbox record carries `pendingShard` (`P#0`…`P#3`, a hash of `eventId`), so only pending records appear in the sparse GSI `PendingByShard` (`pendingShard` + `occurredAt`).
- The relay queries each shard with pagination and sends batches of at most 10.
- For each entry SQS lists as **successful**, it runs `REMOVE pendingShard SET publishedAt` with the condition `attribute_exists(pendingShard)`. Failed entries stay pending and are retried on the next pass.

**Guarantees:**
- **Atomic intent:** an event exists if and only if its order exists (same transaction).
- **At-least-once publication.** A relay crash between send and clear, or an eventually consistent index read, can send an event twice. The `eventId` is the same every time.
- **Effectively-once processing.** The worker records each `eventId` in `ProcessedEvents` in the same transaction as the state change, and checks it before doing any work.
- **No ordering guarantee** across events. Not needed today: there is one event per order.

---

## Payment worker (saga step)

`npm run worker` ([`src/worker/paymentWorker.ts`](src/worker/paymentWorker.ts)) long-polls `order-events-queue` (up to 10 messages, `WaitTimeSeconds` 10, which fits inside the 30 s SQS request timeout) and, for each message:

1. **Validates** the body with zod. An invalid body, an unknown `eventType` or an unknown `schemaVersion` is logged and **left unacked**, so SQS redrives it to the DLQ. A valid `ORDER_CANCELLED` (which belongs on `order-lifecycle-events`, for example from an older relay during a rollout) is acked as `ignored`, never dead-lettered. `payload.items` longer than 97 is rejected before any item is validated, and the logged reason is capped at a few issues and a bounded length.
2. **Deduplicates:** a consistent read of `ProcessedEvents[eventId]`. If the event is already there, the worker acks and stops; the gateway is never called.
3. **Loads the order** with a consistent read. The persisted order is the source of truth for amount, customer and lines. Then:
   - **`INVENTORY_RESERVED`:** claims it (`→ PAYMENT_PENDING`, a conditional update). The claim is refused once the reservation deadline has passed; the worker then cancels the expired reservation itself (`expired`) and acks.
   - **`PAYMENT_PENDING`:** an earlier delivery claimed it and its outcome is not recorded yet. This is **not** stale: the worker resumes at step 4 with the same key.
   - **`PAID` or `CANCELLED`:** acks (`stale`) without charging or writing.
4. **Charges** through `PaymentGateway`, with idempotency key `order-<orderId>`. A redelivery gets the original outcome back. A key the reconciler voided is declined with `PAYMENT_VOIDED` without charging.
5. **Commits** one transaction (see [`src/repositories/saga.ts`](src/repositories/saga.ts)):
   - **Approved:** `Put ProcessedEvents` (`attribute_not_exists(eventId)`) and `PAYMENT_PENDING → PAID` with `paidAt` and `paymentReference`.
   - **Declined:** `Put ProcessedEvents`, `PAYMENT_PENDING → CANCELLED` with `cancelReason`, for each line `reserved -= q, available += q` (guarded `reserved >= q`), and an `ORDER_CANCELLED` outbox event. That is at most 100 actions, exactly the limit at 97 products. The release commits only together with the status change and the event record, so stock is never released twice.
   - Both moves remove the order from the reconciliation index. If the reconciler moved the order first, the condition fails and the worker acks (`stale`).
6. **Deletes the message only after a committed outcome**, or after confirming one was already committed.

| Failure | Behaviour |
|---|---|
| Duplicate delivery (sequential or concurrent) | No second effect. The `ProcessedEvents` or status condition fails, and the message is acked. |
| Transient payment error | Not deleted. Visibility is set to `WORKER_RETRY_DELAY_SECONDS`, and the retry uses the same payment key. |
| Payment succeeded, saga write failed (contention, error) | Not deleted. On redelivery the gateway receives the **same key** and returns the same outcome and reference: one payment effect, one transition. **A real provider must honour idempotency keys** for this to hold; Stripe-style APIs do. |
| Saga write ambiguous (timeout) | Consistent read of `ProcessedEvents`. The message is deleted only if the commit is visible; otherwise it is left for redelivery. |
| Slow processing | A heartbeat extends visibility every `visibility/2` seconds, for at most `WORKER_MAX_PROCESSING_SECONDS`. After that, a stuck message becomes visible again. The heartbeat is not covered by any test. |
| Poison message | Received 5 times, then moved to `order-events-dlq` by SQS. **Redrive changes no order state and releases no stock.** If the order was never claimed, the reconciler cancels it at its reservation deadline. |
| Crash after the claim | The order is `PAYMENT_PENDING`. Redelivery resumes with the same key. If none comes, the reconciler resolves it from the provider's outcome (see below). |

The `SimulatedPaymentGateway` is deterministic:
- it declines when `totalAmountCents > PAYMENT_DECLINE_ABOVE_CENTS` or `customerId` starts with `decline-`;
- for `flaky-` customers it throws a transient error on the **first delivery** (`ApproximateReceiveCount == 1`), so the behaviour survives a worker restart;
- otherwise it approves, with reference `sim_<sha256(key)>`, and remembers each key's outcome the way a real provider would.

Logs for each event include `eventId`, `orderId` and `receiveCount`.

---

## Reservation timeouts and reconciliation

`npm run reconciler` ([`src/reconciler/reconciler.ts`](src/reconciler/reconciler.ts)) makes sure no order stays `INVENTORY_RESERVED` or `PAYMENT_PENDING` forever: an event in the DLQ, a worker that is down, or a stuck relay. Every `RECONCILER_INTERVAL_MS` (default 30 s) it:

1. **Finds candidates without a table scan.** For each shard it queries the sparse `ReconcileByDeadline` index on Orders (`reconcileShard = R#n AND reconcileAt <= now`, oldest first, up to `RECONCILER_BATCH_SIZE`). Only live orders carry the index keys:
   - an `INVENTORY_RESERVED` order is indexed at its `reservationExpiresAt` (`createdAt + RESERVATION_TIMEOUT_MS`);
   - a `PAYMENT_PENDING` order is indexed at its claim time + `PAYMENT_PENDING_TIMEOUT_MS`;
   - terminal moves remove the keys.
   Each pass reads one page per shard and the next pass resumes after it (the query's `LastEvaluatedKey`), whatever happened to the orders on that page. A page of orders that keep failing therefore can't hide newer due orders behind it. When a shard has no more due entries, the next pass starts from the oldest again, and that is when failed orders are retried.
2. **Re-reads each candidate consistently.** The index is eventually consistent, so it only nominates candidates.
3. **Acts with conditional writes:**
   - **Expired reservation:** `→ CANCELLED (RESERVATION_EXPIRED)`, conditioned on the status *and* the deadline, with the stock release and the `ORDER_CANCELLED` outbox event in the same transaction (at most 99 actions).
   - **Stuck payment:** asks the provider about `order-<orderId>`, the same key the worker used:

     | Provider answer | Action |
     |---|---|
     | approved | `→ PAID` with the provider's reference |
     | declined | `→ CANCELLED` with the provider's reason |
     | in flight and still active (the provider decides) | left alone, checked again after `PAYMENT_ATTEMPT_WINDOW_MS` |
     | not found, or in flight but older than the provider's attempt window | `voidAttempt`, a conditional provider-side void: if it voids, `→ CANCELLED (PAYMENT_VOIDED)`; if an approval or decline won the race, act on that; if refused, check again later |
     | no answer (provider error) | left `PAYMENT_PENDING`, logged with `investigate: true` |

     A missing record or an expired timer alone never cancels an order. Only a definitive decline or a confirmed void does.
4. **Logs one `reconcile tick` line per pass**, with counts: `candidates`, `expiredCancelled`, `paymentPaid`, `paymentCancelled`, `skippedNotDue`, `skippedRace`, `skippedInFlight`, `unresolved`, `errors` and `durationMs`.
   - **Pacing:** it waits `RECONCILER_INTERVAL_MS` after every pass, including a full page, a pass where every order failed, and a pass that threw. A backlog drains at up to `RECONCILER_BATCH_SIZE` × `RECONCILE_SHARDS` orders per interval.
   - **Shutdown:** on SIGINT/SIGTERM it finishes the in-flight pass and exits.
   - **Several instances:** every write is conditional, so running more than one reconciler is safe. This isn't covered by a test.

**The payment provider stand-in.** `SimulatedPaymentGateway` records one attempt per key (`IN_FLIGHT`, then `APPROVED` or `DECLINED`) in the `PaymentAttempts` table, so the worker and reconciler processes see the same outcomes across restarts.
- Finalizing requires `IN_FLIGHT`.
- Voiding requires "no attempt, or `IN_FLIGHT` older than the window".
- Both are conditional writes, so a void and a late finalize can never both win.

**Late events.** A worker message for an order the reconciler already cancelled is acked as `stale`, with no charge and no write. Each `ORDER_CANCELLED` event has an id derived from the orderId, so a retry cannot add a second one.

**Orders from earlier milestones** have no deadline. The worker can still claim them, and its claim puts them in the index. To give still-reserved ones a deadline, run the one-off backfill:
- `npm run backfill:reservation-deadlines -- --dry-run`, then without `--dry-run`.
- It scans Orders once; that is acceptable for a migration, but the reconciler itself never scans.
- Its updates are conditional, so it is safe to re-run.
- Orders whose deadline has already passed become due immediately.

**The shard count is fixed once orders exist.** Each live order keeps the `reconcileShard` it was written with, and the reconciler queries only `R#0` to `R#<RECONCILE_SHARDS - 1>`. Lowering the count strands orders in the shards it drops, where no pass finds them. The backfill doesn't help, because it only touches orders that have no shard yet. Choose `RECONCILE_SHARDS` before the first order is created and leave it.

**Deploy order.** Upgrade the workers to Milestone 3 before you enable the reconciler.
- **Why:** a Milestone 2 worker charges an `INVENTORY_RESERVED` order without claiming it first. A reconciler running next to it can cancel that order and release its stock while the charge is in flight. The worker's later `PAID` write then fails its condition, and the customer has been charged for a cancelled order.
- **Order:**
  1. Run the init hook, which adds the index, the `PaymentAttempts` table and the lifecycle queue.
  2. Deploy the Milestone 3 relay, so `ORDER_CANCELLED` goes to `order-lifecycle-events`.
  3. Deploy the Milestone 3 workers, and make sure no Milestone 2 worker is still consuming.
  4. Run the backfill.
  5. Start `npm run reconciler`.

---

## Tables and queues

| Resource | Key | Purpose |
|---|---|---|
| `Inventory` | `productId` | Counters: `stock`, `available`, `reserved`, `priceCents` |
| `Orders` | `orderId`; GSI `ReconcileByDeadline` (`reconcileShard`, `reconcileAt`), sparse, keys only | Order and saga status, plus internal reconciliation fields |
| `Outbox` | `eventId`; GSI `PendingByShard` (`pendingShard`, `occurredAt`), sparse | Events awaiting publication, plus `publishedAt` for those already published |
| `IdempotencyKeys` | `keyHash`; TTL on `expiresAtEpochSeconds` | `requestHash`, `orderId`, `expiresAt` |
| `ProcessedEvents` | `eventId` | The worker's record of each consumed event and its outcome |
| `PaymentAttempts` | `idempotencyKey` | The simulated provider's own record of each payment attempt |
| `order-events-queue` | | Visibility timeout 30 s; RedrivePolicy `maxReceiveCount=5` → DLQ |
| `order-events-dlq` | | Dead letters, retained 14 days |
| `order-lifecycle-events` | | `ORDER_CANCELLED` events. No consumer yet; the payment worker never reads it |

`scripts/localstack-init.sh` creates all of these idempotently. When the queue already exists, it re-applies the queue attributes, so an older environment picks up the DLQ. When Orders exists without `ReconcileByDeadline`, it adds the index with `UpdateTable` and waits until it is ACTIVE; existing orders are kept.

Orders created by milestone 1 remain readable: the saga fields are optional. They have no outbox events, and none are backfilled.

---

## Getting started

Prerequisites: **Node.js `^20.19.0 || ^22.12.0 || >=24.0.0`** and **Docker** with Compose.

The Node range is set by the test toolchain:
- Vite 8, which Vitest 4 installs, requires `^20.19.0 || >=22.12.0`.
- Vitest 4 requires `^20.0.0 || ^22.0.0 || >=24.0.0`.

The application itself needs only Node >= 20.12, for `process.loadEnvFile`.

```bash
git clone <this-repo> && cd event-driven-order-engine
npm ci

cp .env.example .env       # optional: the defaults already match LocalStack
docker compose up -d       # LocalStack; the init hook creates the tables and queues above
npm run seed               # reset local inventory. Run this BEFORE serving traffic.

npm run dev                # API on http://localhost:3000
npm run relay              # in a second terminal: outbox -> SQS
npm run worker             # in a third terminal: payment saga step
npm run reconciler         # in a fourth terminal: expired reservations and stuck payments
```

If your LocalStack container was created before milestone 3, restart it so the init hook adds the new index, table and queue: `docker compose restart`. The hook upgrades the Orders table in place. A container created before milestone 2 needs recreating: `docker compose down && docker compose up -d && npm run seed`. LocalStack keeps data in memory here, so **removing the container discards all of its tables, queues and orders**.

```bash
curl -s -X POST http://localhost:3000/orders \
  -H 'content-type: application/json' -H 'Idempotency-Key: 6f1c2a9e-checkout-0001' \
  -d '{"customerId":"cust-1","items":[{"productId":"FLASH-001","quantity":2}]}'
# 201 {"orderId":"<uuid>", ..., "status":"INVENTORY_RESERVED", ...}
# Repeating the same request returns 200 with the same orderId.

curl -s http://localhost:3000/orders/<uuid>
# A moment later: "status":"PAID","paymentReference":"sim_...". Use customerId "decline-1" to see CANCELLED.
```

Run the checks (LocalStack must be running for the integration tests):

```bash
npm run typecheck
npm run check:imports      # import path convention (see below)
npm test                   # unit + integration
npm run test:unit          # no LocalStack needed
npm run test:integration
```

Vitest 4 switches to a minimal reporter (summary and failures only) when it detects an AI coding agent in the environment. In that case, run `npm test -- --reporter=default` to see per-file results and the diagnostics the concurrency and saga tests print.

`npm run build` compiles `src/` to `dist/`, and `npm start` runs the built API. The relay, worker and reconciler handle SIGINT/SIGTERM by finishing the in-flight batch (the worker also waits for its current long poll, at most `WORKER_WAIT_TIME_SECONDS`) and then exiting. This was checked by hand, not by an automated test. Logs are JSON (Pino); pipe them through `npx pino-pretty` to read them.

### Continuous integration

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs on every pull request to `main` and every push to `main`.

- **Node matrix:** Ubuntu with Node `20.19.0` (the lowest version `engines` allows) and `24.x`. Both versions always report results (`fail-fast: false`).
- **Steps:** `npm ci`, `npm audit --audit-level=high` (a high or critical advisory fails the job), typecheck, build, then the full test suite.
- **LocalStack integration tests:**
  - LocalStack 4.4.0 runs in the job with `docker run`, under its own name and port (4577), with the same read-only init hook as `docker-compose.yml`.
  - [`scripts/ci/wait-for-localstack.sh`](scripts/ci/wait-for-localstack.sh) waits, with a deadline, until the hook reports success, DynamoDB and SQS respond, and the five tables and two queues from `.env.example` exist.
  - LocalStack's logs are printed on failure, and the container is always removed.
  - No AWS account or secrets are used.
- **No skipped tests:**
  - `REQUIRE_LOCALSTACK=1` turns an unreachable LocalStack into a failure instead of a skip.
  - [`scripts/ci/check-vitest-report.mjs`](scripts/ci/check-vitest-report.mjs) then reads Vitest's JSON report. It fails if any test was skipped, if any test file under `test/` is missing, or if an integration file ran no tests. It also prints a per-project summary to the job log and the run summary.

  This needs a separate check because Vitest itself reports success when tests were skipped.

To run the same checks locally, start an isolated LocalStack as below, then:

```bash
scripts/ci/wait-for-localstack.sh oe_fresh_localstack http://localhost:4588
AWS_ENDPOINT=http://localhost:4588 REQUIRE_LOCALSTACK=1 \
  npm test -- --reporter=default --reporter=json --outputFile.json=vitest-report.json
node scripts/ci/check-vitest-report.mjs vitest-report.json
```

### Isolated LocalStack (for verification)

`docker compose up -d` always uses the container name `order_engine_localstack` and port 4566. To verify without touching that instance or its data, start a separate container with the same image, services and init hook on another port. These are the commands used for the [fresh-clone verification](#observed-results-localstack-440), run from the repository root:

```bash
# Isolated instance: own name, host port 4588, in-memory data; the init hook runs on startup.
docker run -d --rm --name oe_fresh_localstack -p 4588:4566 \
  -e SERVICES=sqs,dynamodb -e AWS_DEFAULT_REGION=us-east-1 \
  -v "$PWD/scripts/localstack-init.sh:/etc/localstack/init/ready.d/localstack-init.sh:ro" \
  localstack/localstack:4.4.0
docker logs oe_fresh_localstack 2>&1 | grep "Initialization Completed"   # repeat until it appears

# Point this shell at the isolated instance (API on 3088). Repeat these exports in every
# terminal you use; a shell without them targets localhost:4566.
export AWS_ENDPOINT=http://localhost:4588 PORT=3088

npm run seed       # seeds the isolated instance
npm run dev        # API on http://localhost:3088
npm run relay      # in another terminal, after the exports
npm run worker     # in another terminal, after the exports
npm test           # integration tests create and delete their own tables and queues there

# Optional: re-run the init hook inside the isolated container (idempotent).
docker exec oe_fresh_localstack bash /etc/localstack/init/ready.d/localstack-init.sh

# Cleanup: stop the processes (Ctrl-C / SIGTERM), then stop the container. Because of --rm,
# stopping also removes it, and its in-memory data is discarded.
docker stop oe_fresh_localstack
```

Every command above affects only `oe_fresh_localstack` on port 4588, as long as `AWS_ENDPOINT` is set in that shell. The `docker compose` commands elsewhere in this README act on `order_engine_localstack` instead.

### Import paths

Modules in another folder are imported through `package.json` [`imports`](https://nodejs.org/api/packages.html#subpath-imports) aliases, never with `../`. Same-folder imports keep `./`.

| Alias | `source` condition | Default (plain `node`) |
|---|---|---|
| `#src/*` (and `#src/types`) | `src/*.ts` | `dist/*.js` |
| `#test/*` | `test/*.ts` | none: test code only |
| `#scripts/*` | `scripts/*.ts` | none: script code only |

Only tools that run TypeScript opt in to the `source` condition:
- TypeScript: `customConditions`. This needs `module`/`moduleResolution` `node16`. The package has no `"type"`, so the output is still CommonJS.
- tsx: the `dev`, `seed`, `relay` and `worker` scripts pass `--conditions=source`.
- Vitest: `vitest.config.mts` sets [`ssr.resolve.conditions`](https://vite.dev/config/ssr-options#ssr-resolve-conditions) for the test files. Vitest loads `globalSetup` in a separate environment that no documented resolve option reaches. So `test/integration/globalSetup.ts` imports `../../src/config` with a relative path. That is the guard's one named exception.

`npm start` and `node dist/...` use the default target, so the build runs with plain Node. Running a `.ts` file with tsx outside the npm scripts needs `--conditions=source` too.

`npm run check:imports` ([`scripts/importGuard.ts`](scripts/importGuard.ts)) parses every file in `src/`, `test/` and `scripts/` with the TypeScript parser. It fails, listing each file, line and specifier, on:
- any parent-relative module specifier, in imports, re-exports, `import()`, `require()` or `vi.mock()`. The only exception is `../../src/config` in `test/integration/globalSetup.ts`;
- `src/` importing `#test/*` or `#scripts/*`;
- a `#` alias anywhere in the modules that exception imports.

Comments and filesystem paths are ignored. A unit test runs the same check, so `npm test` and CI enforce it too.

### Configuration

All configuration goes through [`src/config.ts`](src/config.ts) (zod-validated). See [`.env.example`](.env.example) for every variable and its default. A `.env` file is loaded with Node's `process.loadEnvFile`, and shell variables take precedence.

| Variable | Default | Notes |
|---|---|---|
| `AWS_ENDPOINT` | `http://localhost:4566` | Set to `aws` to point the clients at **real AWS** with the default credential chain. Untested: no run against real AWS is recorded |
| `INVENTORY_TABLE`, `ORDERS_TABLE`, `OUTBOX_TABLE`, `IDEMPOTENCY_TABLE`, `PROCESSED_EVENTS_TABLE`, `PAYMENT_ATTEMPTS_TABLE` | `Inventory`, `Orders`, `Outbox`, `IdempotencyKeys`, `ProcessedEvents`, `PaymentAttempts` | Match `scripts/localstack-init.sh` |
| `ORDER_EVENTS_QUEUE`, `ORDER_EVENTS_DLQ`, `ORDER_LIFECYCLE_QUEUE` | `order-events-queue`, `order-events-dlq`, `order-lifecycle-events` | |
| `RESERVATION_TIMEOUT_MS` | `900000` (15 min) | An unclaimed reservation is cancelled after `createdAt +` this. 1 s to 7 days |
| `PAYMENT_PENDING_TIMEOUT_MS` | `1800000` (30 min) | When the reconciler first asks the provider about a claimed order. Must exceed `WORKER_MAX_PROCESSING_SECONDS` and `PAYMENT_ATTEMPT_WINDOW_MS` |
| `PAYMENT_ATTEMPT_WINDOW_MS` | `60000` | Simulated provider: an unfinished attempt older than this can never charge and may be voided. Also the recheck delay |
| `RECONCILER_INTERVAL_MS`, `RECONCILER_BATCH_SIZE`, `RECONCILE_SHARDS` | `30000`, `25`, `4` | The wait after every pass, the page size per shard, and the shard count. The shard count is fixed once orders exist ([why](#reservation-timeouts-and-reconciliation)) |
| `IDEMPOTENCY_TTL_HOURS` | `24` | Logical key lifetime |
| `TX_MAX_ATTEMPTS`, `TX_BASE_DELAY_MS`, `TX_MAX_DELAY_MS` | `8`, `25`, `1000` | Transaction retry budget (full jitter) |
| `OUTBOX_PENDING_SHARDS` | `4` | Partitions of the pending index |
| `RELAY_POLL_INTERVAL_MS`, `RELAY_PAGE_SIZE` | `1000`, `100` | |
| `WORKER_WAIT_TIME_SECONDS`, `WORKER_VISIBILITY_TIMEOUT_SECONDS`, `WORKER_RETRY_DELAY_SECONDS`, `WORKER_MAX_PROCESSING_SECONDS` | `10`, `30`, `5`, `120` | The long poll + 5 s must fit within `SQS_REQUEST_TIMEOUT_MS` (`30000`) |
| `PAYMENT_DECLINE_ABOVE_CENTS` | `100000` | Simulated gateway threshold |
| `PORT`, `DYNAMODB_REQUEST_TIMEOUT_MS`, `LOG_LEVEL` | `3000`, `10000`, `info` | |
| `DYNAMODB_CONNECTION_TIMEOUT_MS` | `10000` | Time to get a connected DynamoDB socket. The AWS SDK also counts the wait for a free socket in the client's 50-socket pool, so under a burst this mostly covers queueing. See [Connection timeout under load](#connection-timeout-under-load). |

Dummy `test` credentials are used **only** when the endpoint host is `localhost`, `127.0.0.1`, `::1` or `localstack`.

---

## API

| Request | Responses |
|---|---|
| `POST /orders` `{ customerId, items: [{ productId, quantity }] }`, optional `Idempotency-Key` header | `201` new order (with `Location`) · `200` idempotent replay · `400` `VALIDATION_ERROR`, `MALFORMED_JSON`, `TOO_MANY_ITEMS` (> 97 distinct products), `AMOUNT_OVERFLOW`, `INVALID_IDEMPOTENCY_KEY` · `404` `PRODUCT_NOT_FOUND` · `409` `{ "error": "INSUFFICIENT_STOCK", "productId" }` · `422` `IDEMPOTENCY_KEY_REUSED` · `503` `SERVICE_UNAVAILABLE`, retryable, with `Retry-After` (transaction contention, or the price lookup could not connect to DynamoDB) · `500` `{ "error": "INTERNAL_ERROR", "requestId" }` |
| `GET /orders/:id` | `200` order with its current status · `404` |

**`400 VALIDATION_ERROR` body:** `{ "error": "VALIDATION_ERROR", "issues": [...] }`, with Zod 4 issue objects (`code`, `path`, `message`, plus code-specific fields).
- At most 20 issues are returned; if more were found, `issuesOmitted` gives the count.
- Each message is capped at 200 characters, and an `unrecognized_keys` issue lists at most 20 keys (`keysOmitted` counts the rest).
- `items` may hold at most 97 raw lines. That count is checked before any line is validated, so an oversized array yields one `too_big` issue.
- Separately, after duplicate `productId`s are merged, an order may contain at most 97 distinct products (`TOO_MANY_ITEMS`). With today's equal limits, a request that passes the line-count check always passes this one too.

The server sets `orderId`, timestamps, unit prices (taken from inventory), totals (integer cents) and status; clients can't send any of them. Every response carries an `X-Request-Id`, and every log line for the request includes `requestId` (plus `orderId` once one exists).

---

## Project structure

```
src/
├── app.ts, server.ts             # HTTP API (createApp) and its process
├── bin/relay.ts, bin/worker.ts   # npm run relay / npm run worker (graceful shutdown)
├── bin/reconciler.ts             # npm run reconciler (graceful shutdown)
├── domain/orderLifecycle.ts      # The state machine: every allowed transition, its owner and condition
├── reconciler/reconciler.ts      # Expired reservations and stuck payments
├── config.ts, logger.ts, errors.ts
├── aws/clients.ts                # DynamoDB (default / no-retry) and SQS clients
├── domain/orderMath.ts           # Line aggregation, 97-product limit, overflow-safe totals
├── domain/events.ts              # ORDER_CREATED outbox record, shards, SQS envelope
├── repositories/
│   ├── orderCreation.ts          # The single creation transaction + cancellation mapping
│   ├── transactions.ts           # Bounded, jittered retries of an identical TransactWriteItems
│   ├── inventoryActions.ts       # Guarded reserve/release actions, condition-failure diagnosis
│   ├── idempotency.ts            # Key format, hashing, canonical request hash, record reads
│   ├── saga.ts                   # PAID / CANCELLED+release transactions, ProcessedEvents
│   ├── orderTransitions.ts       # Claim, expiry cancellation, payment resolution, reschedule
│   ├── inventory.ts, orders.ts   # Reads
│   └── dynamoErrors.ts           # Definite vs ambiguous failure classification
├── services/orderService.ts      # Create / replay / resolve-unknown-outcome policy
├── relay/outboxRelay.ts          # Polling relay
├── worker/paymentWorker.ts       # Saga payment step
├── payments/paymentGateway.ts    # PaymentGateway, recovery (lookup / void) + deterministic simulator
├── payments/paymentAttemptStore.ts # The simulator's attempt records: in memory or DynamoDB
├── types/index.ts                # Zod schemas: orders, inventory, events, idempotency
└── validation.ts                 # Caps on validation issues in HTTP responses and worker logs
test/unit/                        # No external dependencies
test/integration/                 # LocalStack: per-test-file tables and queues; REQUIRE_LOCALSTACK gate
scripts/localstack-init.sh        # Idempotent tables, TTL, queues, DLQ redrive
scripts/ci/                       # CI: LocalStack readiness, no-skip check of the Vitest report
scripts/backfillReservationDeadlines.ts # One-off: deadlines for orders from earlier milestones
scripts/importGuard.ts            # npm run check:imports: no ../ imports, no test/script aliases in src
scripts/loadtest.ts               # npm run loadtest: dedicated LocalStack + built API + autocannon
scripts/coverageSummary.ts        # npm run coverage: totals overall (src/ + scripts/) and for src/
measurements/                     # Raw load-test and coverage results, named by commit
.github/workflows/ci.yml          # GitHub Actions: Node matrix, audit, LocalStack integration tests
```

---

## Dependencies and security

`npm audit` reports **0 vulnerabilities**, including dev dependencies. Dev-only tooling includes `@vitest/coverage-v8` (pinned to the installed Vitest, 4.1.12) and `autocannon` 9 for the load test.

**Zod 3 → 4.6.7 ([GHSA-mrhx-c7xc-m3w5](https://github.com/advisories/GHSA-mrhx-c7xc-m3w5)).** Zod 3 recorded one issue for every invalid array element, with no limit. The upgrade fixes that. In addition, request `items` and event `payload.items` are now length-checked before any element is validated, and 400 bodies and worker logs are capped (see [API](#api)).

Observed results for the tested inputs, where each array was filled with empty objects up to the size limit:

| Tested input | Before (Zod 3.25.76) | After (Zod 4.6.7 + length checks) |
|---|---|---|
| `POST /orders`, ~100 KB body (the JSON limit), 34,066 empty items | 68,133 issues; 8.3 MB of issue JSON in the 400 response; ~23 MB heap | 1 issue (`too_big` on `items`); 400 response under 1 KB; ~2.4 MB heap |
| SQS message, ~256 KiB (the SQS limit), 87,314 empty `payload.items` | 261,942 issues; ~35 MB of issue text; ~90 MB heap | 1 issue; ~5.8 MB heap; the logged reason is capped |

Heap figures are single in-process measurements of the parse step, not load-test results.

**Vitest 3.2.7 → 4.1.12** (dev only) removed the critical tinypool advisories and the @vitest/mocker advisory that the old test runner pulled in. As part of that upgrade, `vitest.config.ts` was renamed to `vitest.config.mts`: Vite 8 warns about ESM syntax in a file it loads as CommonJS. The test discovery, isolation and file-parallelism settings are unchanged.

## Design decisions and tradeoffs

**Single transaction, not reserve-then-compensate.** Milestone 1 reserved stock first, then wrote the order and released the stock if that write failed. It worked, but an ambiguous failure could strand stock, and the compensation path was the most complex code in the service. Folding the reservation, the order, the outbox event and the idempotency claim into one `TransactWriteItems` removes partial states entirely: there is nothing to compensate, and unknown outcomes are all-or-nothing. The costs:
- **The 100-action limit.** Three actions are fixed, so an order can hold at most **97 distinct products**. That is fine for a storefront cart; larger orders would need splitting.
- **Contention.** Transactions on a hot item can be cancelled with `TransactionConflict`. They are retried with bounded, jittered backoff and never reported as out-of-stock.

LocalStack never produced conflicts in testing, so that path is unit-tested only (see [What is and isn't verified](#what-is-and-isnt-verified)).

**Outbox + polling relay, not DynamoDB Streams.** Polling a sparse GSI is easy to run locally, easy to test (crash windows, mixed batch results) and easy to reason about: a record is pending until SQS accepted it. The costs:
- Polling latency (`RELAY_POLL_INTERVAL_MS`) and read cost while idle.
- GSI reads are eventually consistent, so an already-published record can be re-sent. That is absorbed by the consumer.

Pending records are spread over 4 shards so the index has no single hot partition key. A Streams + Lambda relay would cut both latency and idle cost; it is on the roadmap.

**Idempotency records in DynamoDB, with TTL as cleanup only.** The key record is written in the same transaction as the order, so a key can never point to an order that doesn't exist, and concurrent duplicates are decided by the condition, not by a read-then-write race. The application enforces expiry itself, because TTL deletion may lag. Storing a body fingerprint is what allows `422` on misuse instead of silently returning a different order.

**At-least-once + idempotent consumer, not exactly-once.** SQS standard queues deliver at least once, and the relay can also re-send. Rather than chase end-to-end exactly-once delivery, each consumer effect is guarded by:
- `ProcessedEvents(eventId)`, written atomically with the state change;
- conditional status transitions;
- a stable payment idempotency key, so even "charged but not recorded" converges to a single payment.

FIFO queues would add ordering and 5-minute deduplication, but cost throughput and still wouldn't cover a relay that re-sends after 5 minutes.

**DLQ policy.** After 5 receives (`maxReceiveCount=5`, 30 s visibility), a message moves to `order-events-dlq`, which is retained for 14 days. The worker never deletes a message it couldn't process, so invalid payloads, unknown event types and repeated failures all end up there rather than being dropped. Moving to the DLQ is deliberately **not** a business decision: it doesn't cancel the order or release stock, because a poison message says nothing about whether the customer should pay. If the order was never claimed, the reconciler cancels it at its reservation deadline and releases the stock; that is a timeout, not a verdict on the message. Transient payment failures use a short visibility delay, so they retry quickly and only reach the DLQ if they persist.

**Reservation timeouts: a GSI, not a scan.** The reconciler only reads orders that are due, from a sparse index whose keys exist only while an order is live.
- **Cost:** scanning Orders would grow with every order ever created; the index grows only with live orders, and it is keyed by deadline.
- **Partition key:** it is a hashed shard (`R#0..R#3`), not `status`, so all live orders don't share one hot partition. This is the same pattern as the outbox index.
- **Tradeoffs:** extra write cost on each transition, and an eventually consistent index. The second one is harmless because every decision re-reads the order and conditions the write on its current status and deadline.

**Why `PAYMENT_PENDING`.** Without it, the reconciler can't tell "nobody picked this order up" from "a payment may be in flight".
- **Before the charge:** the worker claims the order with a conditional write, refused after the reservation deadline. From then on the reservation timeout no longer applies, and only the provider's outcome decides.
- **Exactly one winner:** the claim and the expiry cancellation condition on the same status, so exactly one of them wins, whatever the clocks say. Clock skew only changes which one.
- **Cancelling a pending payment** requires a definitive decline or a provider-side void, never a missing record or an expired timer. Otherwise a slow but successful charge could follow a cancellation.

**At-least-once and races in reconciliation.** Nothing here relies on exactly-once:
- Each transition conditions on the current status, so of two racing writers one wins and the other writes nothing.
- Stock is released only in the transaction that moves the order into `CANCELLED`.
- `ORDER_CANCELLED` ids are derived from the orderId.
- Payments reuse one key per order.

So a redelivered message, a second reconciler pass, or the worker and reconciler acting at once all converge on one outcome. The 100-order race test checks exactly that.

---

## Roadmap

- **Streams-based relay** (DynamoDB Streams → Lambda → SQS) to replace polling.
- **Reconciliation, remaining:**
  - resolve creation attempts logged with `reconcile: true`;
  - an operator tool for dead-lettered events (their orders are already released by the reservation timeout);
  - alerts on `unresolved` and `investigate: true`.
- **A consumer for `order-lifecycle-events`** (notifications, analytics).
- **Fulfillment and shipping steps** of the saga, after `PAID`.
- **Price snapshot** inside the creation transaction. Today, a price change between lookup and reservation is accepted.
- **AWS deployment with IaC** (CDK or Terraform): tables, GSI, TTL, queues, DLQ, alarms on DLQ depth.

---

## License

[MIT](LICENSE)
