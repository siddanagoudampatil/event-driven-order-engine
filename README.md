# Event-Driven Order Engine

[![CI](https://github.com/siddanagoudampatil/event-driven-order-engine/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/siddanagoudampatil/event-driven-order-engine/actions/workflows/ci.yml?query=branch%3Amain)

An order backend in Node.js and TypeScript that prevents overselling under concurrent requests and runs a payment saga over SQS with at-least-once delivery, verified against LocalStack 4.4.0 with a simulated payment provider (no AWS deployment, no real payments).

## Results

- **No oversell under contention:** in a LocalStack integration test, 500 concurrent single-unit order requests competing for 100 units in stock produced exactly 100 successful orders (`201`) and 400 insufficient-stock responses (`409`). [Evidence](#guarantees-and-evidence).
- **Recovery is tested:** duplicate deliveries, a relay crash between sending and clearing an event, and a worker that dies after the provider records a payment attempt each leave the order with at most one payment and a single inventory effect. [Evidence](#guarantees-and-evidence).

These results come from LocalStack and a simulated payment provider, not AWS or a real payment service ([Known limits](#known-limits)).

## Architecture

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
  REL -.->|"ORDER_CANCELLED events"| LQ[["SQS order-lifecycle-events<br/>(no consumer yet)"]]
  style IDK stroke-dasharray: 5 5
```

- **Order API** (`npm run dev`): `POST /orders` commits one DynamoDB transaction. It reserves stock with guarded updates, writes the order and an `ORDER_CREATED` outbox event, and claims the `Idempotency-Key` when one is sent (dashed box). All of it commits, or none of it.
- **Outbox relay** (`npm run relay`): publishes pending outbox events to SQS.
- **Payment worker** (`npm run worker`): claims the order (`PAYMENT_PENDING`), charges it through the simulated provider, then moves it to `PAID`, or to `CANCELLED` with its stock released. A repeat delivery is recognised and changes nothing.
- **DLQ:** SQS moves a message to `order-events-dlq` after 5 deliveries that were never acknowledged. That changes no order and no stock.
- **Reconciler** (`npm run reconciler`): doesn't read SQS. It queries Orders for orders past their deadline. It cancels expired reservations, and for a `PAYMENT_PENDING` order it asks the provider before acting; if the outcome can't be determined, the order stays pending.

The order lifecycle diagram and the internals are in [docs/DESIGN.md](docs/DESIGN.md).

## Guarantees and evidence

Each guarantee is checked by an automated test against LocalStack 4.4.0, unless the row says unit test. "Single inventory effect" means the order's stock moves once in total, however many deliveries or cancellation attempts compete for it.

| Guarantee | Test file | What the test checks |
|---|---|---|
| **No oversell** | [`test/integration/concurrency.test.ts`](test/integration/concurrency.test.ts) | The [500-request result](#results), sent concurrently through the real HTTP API on LocalStack, with each `409` being `INSUFFICIENT_STOCK` and no other status; final counters `stock=100, reserved=100, available=0` (consistent read); one outbox record per created order. |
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
| **Also tested against LocalStack** | [`test/integration/relay.test.ts`](test/integration/relay.test.ts), [`test/integration/saga.test.ts`](test/integration/saga.test.ts), [`test/integration/reconciliation.test.ts`](test/integration/reconciliation.test.ts) | Relay pagination and mixed-success batches (only accepted entries are cleared; the partial failure is injected). A `flaky-` payment that fails on the first delivery and succeeds on redelivery. "Payment succeeded, saga write didn't commit": redelivery reuses the payment key, giving one payment and one transition (a test wrapper makes the write fail once). The reconciliation tests run the worker, reconciler and simulated provider in one process, with separate provider instances over the shared `PaymentAttempts` table, as the two processes would. |
| **Reconciler keeps making progress** | [`test/integration/reconciliation.test.ts`](test/integration/reconciliation.test.ts), [`test/unit/reconciler.test.ts`](test/unit/reconciler.test.ts) | A full page of orders that keep failing doesn't block newer due orders in the same shard, and every pass is followed by the configured wait. |

## Measurements (on LocalStack, local laptop)

These numbers reflect LocalStack running in Docker on one laptop. They are not AWS capacity and don't predict how DynamoDB or SQS would perform.

**Environment:**
- **Machine:** Apple M5, 10 cores, 16 GiB RAM.
- **Software:** macOS 27.2.1 (Darwin 27.2.0), Node v24.24.0, npm 11.21.3, LocalStack 4.4.0 (`localstack/localstack:4.4.0`).
- **Docker:** 29.8.2. The engine has 10 CPUs and 8 GiB, and no CPU or memory limit was set on the LocalStack containers.

### Test suite

**293 tests: 255 unit, 38 integration; 293 passed, 0 skipped, 0 failed.**
- **When and where:** run on 2026-12-15 at commit `5a3d3fc`, from a fresh clone with no `dist/`, in the environment above.
- **Isolation:** against an isolated LocalStack 4.4.0 container with `REQUIRE_LOCALSTACK=1`, so an unreachable LocalStack fails the run instead of skipping it.
- **Other checks:** `npm ci` and `npm audit --audit-level=high` reported 0 vulnerabilities; typecheck and `npm run check:imports` passed.
- **Variable splits in that run:** the saga burst ended 75 PAID / 25 CANCELLED, and the 100-order reconciliation race 10 PAID / 90 CANCELLED, with counters matching. These splits vary from run to run, and the tests assert the invariants, not the splits.

**Hosted CI**, separately: GitHub Actions runs the same suite on Ubuntu with Node 20.19.0 and Node 24.x, each against its own LocalStack 4.4.0 with the simulated payment provider. The latest run on main, [run 50024891637](https://github.com/siddanagoudampatil/event-driven-order-engine/actions/runs/50024891637) for `8d0abfb` on 2026-12-17, passed both jobs (Node 20.19.0 and Node 24.22.3) with 293 tests each, 0 skipped.

### Coverage

`npm run coverage` runs the full suite (unit and integration together: 293 passed, 0 skipped) with V8 coverage. Coverage and load were measured at commit `25d9c10`, with a clean working tree; the code has not changed since.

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
- **Setup:** the [no-oversell scenario](#results) again, at 50 connections through autocannon.
- **Responses:** the same split of `201` and `409 INSUFFICIENT_STOCK`, with each 409 naming that product. Nothing else, and no timeouts or connection errors.
- **Final counters:** `reserved` equal to the starting stock and `available=0`, so there was no oversell.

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

## Quick start

Prerequisites: Node.js `^20.19.0 || ^22.12.0 || >=24.0.0` and Docker with Compose. The Node range is explained in [OPERATIONS.md](docs/OPERATIONS.md#local-setup).

**Run:**

```bash
git clone https://github.com/siddanagoudampatil/event-driven-order-engine.git && cd event-driven-order-engine
npm ci
cp .env.example .env       # optional: the defaults already match LocalStack
docker compose up -d       # LocalStack on port 4566; the init hook creates the tables and queues
npm run seed               # reset local inventory. Run this BEFORE serving traffic.

npm run dev                # API on http://localhost:3000
npm run relay              # in a second terminal: outbox -> SQS
npm run worker             # in a third terminal: payment saga step
npm run reconciler         # in a fourth terminal: expired reservations and stuck payments
```

```bash
curl -s -X POST http://localhost:3000/orders \
  -H 'content-type: application/json' -H 'Idempotency-Key: 6f1c2a9e-checkout-0001' \
  -d '{"customerId":"cust-1","items":[{"productId":"FLASH-001","quantity":2}]}'
# 201 {"orderId":"<uuid>", ..., "status":"INVENTORY_RESERVED", ...}
# Repeating the same request returns 200 with the same orderId.

curl -s http://localhost:3000/orders/<uuid>
# A moment later: "status":"PAID","paymentReference":"sim_...". Use customerId "decline-1" to see CANCELLED.
```

**Test** (LocalStack must be running for the integration tests):

```bash
npm run typecheck
npm run check:imports      # import path convention
npm test                   # unit + integration
npm run test:unit          # no LocalStack needed
npm run test:integration
```

`docker compose` always uses the container `order_engine_localstack` on port 4566, and removing it discards its data. To verify without touching it, use an isolated LocalStack on another port with `REQUIRE_LOCALSTACK=1`. [OPERATIONS.md](docs/OPERATIONS.md) has those commands, plus the CI-equivalent run, upgrading an older LocalStack container, configuration and import paths.

## Known limits

- **LocalStack only.** Verification was against LocalStack 4.4.0, which emulates DynamoDB and SQS.
  - **No AWS deployment:** the repository has no verified AWS deployment and no infrastructure as code. Setting `AWS_ENDPOINT=aws` points the clients at real AWS, but no run there is recorded.
  - **Transaction conflicts:** LocalStack never produced a real DynamoDB transaction conflict, so the conflict retries and the `503` when the retry budget runs out are covered by unit tests only.
  - **Not a scale measure:** the 500-request test and the load numbers come from one LocalStack container on one laptop. They show correctness under concurrency and LocalStack's speed, not AWS capacity.
  - **CPU-starved LocalStack:** at 0.5 CPU, the 500-request tests fail with `503`s (see [Connection timeout under load](docs/OPERATIONS.md#connection-timeout-under-load)).
- **Simulated payment provider.** There is no live payment integration.
  - `SimulatedPaymentGateway` approves or declines by rule (a `decline-` customer prefix, or an amount limit). Its `PaymentAttempts` table stands in for a provider's own records.
  - Recovery relies on the provider honouring idempotency keys, reporting in-flight attempts, and voiding an attempt so it can never charge. A real provider would have to offer equivalents.
  - An order whose payment outcome can't be determined stays `PAYMENT_PENDING` until someone investigates.
- **The shard count is fixed once orders exist.** Orders keep the `reconcileShard` they were written with, so changing `RECONCILE_SHARDS` later can strand them, and the backfill can't move them ([details](docs/DESIGN.md#backfill-and-sharding)).
- **Deploy order.** Upgrade the workers to Milestone 3 before you enable the reconciler. A Milestone 2 worker charges without claiming the order first, so a reconciler running beside it could cancel an order whose charge is in flight ([full order](docs/DESIGN.md#deploy-order)).
- **Designed to be safe, but untested:**
  - overlapping reconcilers: every write is conditional on the current status, but no test runs two at once;
  - the visibility heartbeat that extends a message's visibility during slow processing.
- **Unit tests only:** the worker's handling of an ambiguous saga write.
- **Checked by hand only:**
  - graceful shutdown (SIGINT/SIGTERM) of the relay, worker and reconciler;
  - the reconciler running as its own process.

## Documentation

- [docs/DESIGN.md](docs/DESIGN.md): order lifecycle, the creation transaction, idempotency, outbox and relay, the payment worker, the `PAYMENT_PENDING` / void flow, the reconciler, sharding and backfill, deploy order, tables, API, design decisions, roadmap.
- [docs/OPERATIONS.md](docs/OPERATIONS.md): local setup, testing, CI, isolated LocalStack, import paths, configuration, connection timeout under load, project structure, dependencies and security.

## License

[MIT](LICENSE)
