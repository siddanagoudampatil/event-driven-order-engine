# Event-Driven Order Engine

An order API in Node.js and TypeScript designed to **prevent overselling inventory under concurrent requests**. Each reservation is a guarded DynamoDB update: the condition `available >= :q` and the counter change are applied atomically in a single write, so the availability check and the decrement can't be split by another request. In the tested scenario (500 concurrent single-unit orders against 100 units, see [Observed results](#observed-results-localstack-440)), exactly 100 orders succeeded and none oversold. The API runs locally against DynamoDB emulated by [LocalStack](https://localstack.cloud/). An SQS queue is also provisioned for milestone 2 but is currently unused.

Milestone 1 (this repo today) is the synchronous order API and its concurrency and failure handling. The SQS worker, saga, and outbox are on the [roadmap](#roadmap).

---

## What's implemented / How it's verified

| Behavior | How it's verified |
|---|---|
| **No oversell under contention**: 500 concurrent `POST /orders` for 1 unit against 100 in stock gives exactly 100 × `201` and 400 × `409 INSUFFICIENT_STOCK` (`productId: FLASH-001`). The final consistent read shows `stock=100, reserved=100, available=0`. | [`test/integration/concurrency.test.ts`](test/integration/concurrency.test.ts) (real HTTP API + LocalStack) |
| Multi-product orders reserve all-or-nothing: one out-of-stock item leaves the other item's counters unchanged | [`test/integration/orders.test.ts`](test/integration/orders.test.ts) |
| Order-write failure handling: a definite failure releases the reservation, an ambiguous failure keeps it, and an ambiguous-but-committed write is confirmed by a consistent read | [`test/integration/orders.test.ts`](test/integration/orders.test.ts), [`test/unit/orderService.test.ts`](test/unit/orderService.test.ts) |
| Only a confirmed stock condition produces `409`. Transaction conflicts, unexplained cancellations, throttling, missing or malformed items, and timeouts do not. | [`test/unit/inventoryRepository.test.ts`](test/unit/inventoryRepository.test.ts) |
| Duplicate product lines are merged before reserving. More than 100 distinct products is rejected before any write. Quantity and money overflow are rejected. | [`test/unit/orderMath.test.ts`](test/unit/orderMath.test.ts), [`test/unit/inventoryRepository.test.ts`](test/unit/inventoryRepository.test.ts) |
| Strict input: client-sent prices, status, ids, timestamps, empty `items`, and nonpositive quantities return `400` | [`test/unit/schemas.test.ts`](test/unit/schemas.test.ts) |
| HTTP error mapping: malformed JSON `400`, unknown product `404`, sanitized `500` (no stack traces or AWS errors) | [`test/unit/app.test.ts`](test/unit/app.test.ts) |
| LocalStack-only dummy credentials, real-AWS opt-in | [`test/unit/config.test.ts`](test/unit/config.test.ts) |

### Observed results (LocalStack 4.4.0)

The 500-request concurrency test printed these results against LocalStack 4.4.0:

```
peak simultaneous in-flight requests at the server: 500
HTTP 201: 100
HTTP 409: 400                       (every 409 body: {"error":"INSUFFICIENT_STOCK","productId":"FLASH-001"})
409 evidence: condition-image=400   (the follow-up-read fallback was not used)
distinct 201 orderIds: 100; stored orders (consistent read): 100
final FLASH-001 (consistent read): stock=100 reserved=100 available=0
```

No other status codes and no connection errors occurred. LocalStack returned the item image (`ALL_OLD`) with each failed conditional update, so all 400 conflicts were classified from the item as the condition saw it. The follow-up read described below was not used in these runs.

**Fresh-clone verification:** the [Getting started](#getting-started) walkthrough (`npm ci` → `docker compose up -d` from an empty LocalStack → `npm run seed` → `npm run dev` → the curl examples), `npm run typecheck`, `npm run build`, and `npm test` all passed from a fresh `git clone` of commit `655f73e`. All **92 tests passed** (84 unit, 8 integration, 0 skipped). The run used an isolated LocalStack 4.4.0 instance with port overrides (`AWS_ENDPOINT=http://localhost:4577`, `PORT=3077`), so it didn't touch an existing dev instance. The fresh clone produced the same concurrency results shown above.

The integration tests create their own uniquely named tables and drop them afterwards, so they don't touch the data `npm run seed` writes. If LocalStack is **unreachable**, the integration suite is skipped with a banner saying the no-oversell test has not run. If LocalStack is reachable and anything fails, the run fails.

---

## How the no-oversell design works

Each inventory item stores four numbers:

| Attribute | Meaning |
|---|---|
| `stock` | Units owned. Only the seed writes it. |
| `available` | Units that can still be reserved |
| `reserved` | Units held by orders |
| `priceCents` | Integer price in cents |

**Invariant:** `available + reserved = stock`, `available >= 0`, `reserved >= 0`.

A reservation is a single conditional `UpdateItem`:

```
UpdateExpression:    SET reserved = reserved + :q, available = available - :q
ConditionExpression: attribute_exists(productId) AND available >= :q
```

**Why the invariant holds on every write.** DynamoDB evaluates the condition and applies the update atomically on a single item. No other write to that item can land between "is there enough?" and "take it". Each update adds `:q` to one counter and subtracts the same `:q` from the other, so the sum stays equal to `stock`. The guard `available >= :q` is checked against the item's current value, so `available` can't go below zero. Release is the mirror image (`reserved >= :q`). An order for several distinct products uses one `TransactWriteItems` with one guarded update per product, so it reserves all of them or none.

**When a request gets `409`.** Only when DynamoDB rejected the guarded update because of its condition (a `ConditionalCheckFailedException`, or a transaction cancellation reason of `ConditionalCheckFailed` for that product). The service then works out *which* clause failed:

1. **Item image (preferred).** The update asks for `ReturnValuesOnConditionCheckFailure: ALL_OLD`, so DynamoDB returns the item exactly as the condition saw it. `available < :q` in that image means `409`. An image that shows enough stock, or no numeric `available`, does not.
2. **Elimination (fallback when no image comes back).** A strongly consistent read only rules out the other clause. A missing item means `404`, and a malformed item means `500`. If the item exists and is well-formed, `attribute_exists(productId)` held, so `available >= :q` is the only clause that can have failed. The stock level the read *currently* shows is never used, so a request can't get a `409` just because stock is low now. **This fallback assumes inventory records are not deleted, reseeded, or replaced while orders are being served.** If one were deleted and recreated, or reseeded, between the failed update and the read, the read could describe a different item than the one the condition evaluated. That is why `npm run seed` must run before traffic. In the [observed runs](#observed-results-localstack-440) this fallback was not used, because LocalStack returned the item image with every failed update.

A transaction conflict, throttling, a timeout, or a cancellation without usable reasons never produces `409`. The concurrency test prints which path explained each `409`, and whether LocalStack returned the item image.

**How the test makes 500 requests truly concurrent.** Firing 500 `fetch()` calls at once opens 500 TCP connections in one burst. In the macOS test environment, that burst overflowed the listening socket's accept queue, which was capped at 128 connections (`kern.ipc.somaxconn = 128`). Only 128 requests were answered, and the rest failed with `ECONNRESET` before the API saw them. A bare `node:http` server with no app code showed the same limit, so the resets came from the test client's connection burst, not the API. The test therefore opens its 500 connections in batches, waiting until the server has accepted each batch, and only then writes all 500 requests at once, one per connection (raw HTTP/1.1, so no client pool can limit concurrency). The server records the peak number of requests in flight at once: 500 in the observed runs.

**What the concurrency test shows, and what it doesn't.** It shows the observable consequences under heavy contention: exactly `stock` successes, every other request a confirmed `409`, no other outcomes, 100 distinct stored orders, and final counters of 100/100/0. A final read can't show every intermediate state. That part of the argument rests on each write being a single guarded atomic update.

---

## Failure handling and the stranded-stock tradeoff

The order is written *after* stock is reserved, with `PutItem` + `attribute_not_exists(orderId)`. The two writes aren't in one transaction, so the service has to decide what to do when the second one fails.

| Situation | What the service does |
|---|---|
| Order write **definitely** failed (DynamoDB rejected it) | Releases the reservation once, logs the outcome, returns a sanitized `500` |
| Order write **ambiguous** (timeout, connection reset, 5xx) | Strongly consistent read of the order. Returns `201` only if the stored order equals the one attempted. Otherwise it keeps the reservation, logs `reconcile: true` with `orderId` and products, and returns `500`. |
| Reservation or release **ambiguous** | Never assumes either outcome. Logs `reconcile: true` and returns `500`. |

Non-idempotent writes (single-item reserve and release, and the order `PutItem`) go through a DynamoDB client with `maxAttempts: 1`. That way the SDK never silently replays a timed-out decrement. Multi-item transactions use an explicit `ClientRequestToken`, so SDK retries of the same transaction are deduplicated by DynamoDB.

**Tradeoff:** when an outcome can't be proven, the service keeps the reservation. That can **strand stock** (units reserved for an order that doesn't exist) until someone reconciles it using the `reconcile: true` logs. The service writes an order only after its reservation has succeeded. This design accepts stranded stock to avoid overselling. Automated reconciliation is on the roadmap.

---

## Getting started

These steps, followed by `npm run typecheck`, `npm run build` and `npm test` (92 tests, 0 skipped), passed from a fresh `git clone` of commit `655f73e`, using an isolated LocalStack 4.4.0 instance with port overrides. See [Observed results](#observed-results-localstack-440).

Prerequisites: **Node.js >= 20.12** (it uses native `.env` loading) and **Docker** with Compose.

```bash
git clone <this-repo> && cd event-driven-order-engine
npm ci                     # install exact locked dependencies

cp .env.example .env       # optional: the defaults already match LocalStack
docker compose up -d       # LocalStack: the init hook creates the Inventory and Orders tables and order-events-queue
npm run seed               # reset local inventory. Run this BEFORE serving traffic.
npm run dev                # API on http://localhost:3000 (tsx watch)
```

`npm run seed` overwrites `stock`, `reserved` and `available` for the sample products (`FLASH-001`: 100 units at $19.99, `WIDGET-002`, `GADGET-003`). Running it while orders are in flight would discard their reservations. It refuses to run against anything but a local LocalStack endpoint.

Create and fetch an order (in another terminal):

```bash
curl -s -X POST http://localhost:3000/orders \
  -H 'content-type: application/json' \
  -d '{"customerId":"cust-1","items":[{"productId":"FLASH-001","quantity":2}]}'
# 201 {"orderId":"<uuid>","customerId":"cust-1","items":[{"productId":"FLASH-001","quantity":2,"unitPriceCents":1999}],
#      "totalAmountCents":3998,"status":"INVENTORY_RESERVED","createdAt":"...","updatedAt":"..."}

curl -s http://localhost:3000/orders/<uuid>
# 200 with the same order, or 404 {"error":"ORDER_NOT_FOUND"}
```

Run the checks (LocalStack must be running for the integration tests):

```bash
npm run typecheck
npm test                   # unit + integration (includes the 500-request concurrency test)
npm run test:unit          # no LocalStack needed
npm run test:integration
```

Other scripts: `npm run build` compiles `src/` to `dist/`. `npm start` builds, then runs `node dist/server.js`. Logs are JSON (Pino). For readable local logs, run `npm run dev | npx pino-pretty`.

### Configuration

`src/config.ts` reads `process.env`. If a `.env` file exists in the working directory, it is loaded first with Node's `process.loadEnvFile`. Variables already set in your shell take precedence over `.env`.

| Variable | Default | Notes |
|---|---|---|
| `AWS_ENDPOINT` | `http://localhost:4566` | Set to `aws` to use **real AWS** (no endpoint override) |
| `AWS_REGION` | `us-east-1` | |
| `INVENTORY_TABLE` / `ORDERS_TABLE` | `Inventory` / `Orders` | Match `scripts/localstack-init.sh` |
| `ORDER_EVENTS_QUEUE` | `order-events-queue` | Not used until milestone 2 |
| `PORT` | `3000` | |
| `DYNAMODB_REQUEST_TIMEOUT_MS` | `10000` | Per-attempt timeout. A timed-out write is treated as ambiguous. |
| `LOG_LEVEL` | `info` | Pino level |

Dummy `test` credentials are used **only** when the endpoint host is `localhost`, `127.0.0.1`, `::1` or `localstack`. With `AWS_ENDPOINT=aws` (or any other endpoint), the SDK's default credential provider chain is used: environment variables, shared config/SSO, or an instance/task role. Because an unset `AWS_ENDPOINT` means LocalStack, you have to opt in to real AWS explicitly.

### Resetting local data

LocalStack here keeps data in memory. If you see a `MALFORMED_INVENTORY` error in the logs (for example, an item written before `available` existed), reset and reseed:

```bash
docker compose down && docker compose up -d && npm run seed
```

If `npm run seed` reports a missing table, check `docker logs order_engine_localstack` for the init hook's output. LocalStack runs `scripts/localstack-init.sh` directly, so the file must be executable. Git records it as mode `100755` (it was originally committed as `100644`), and the fresh clone of commit `655f73e` checked it out as executable. A `Permission denied` there means the file isn't executable in your checkout. Run `chmod +x scripts/localstack-init.sh`, then recreate the container.

---

## API

| Request | Responses |
|---|---|
| `POST /orders` `{ customerId, items: [{ productId, quantity }] }` | `201` order (with `Location` header) · `400` `VALIDATION_ERROR` with Zod `issues`, `MALFORMED_JSON`, `TOO_MANY_ITEMS`, `AMOUNT_OVERFLOW` · `404` `PRODUCT_NOT_FOUND` · `409` `{ "error": "INSUFFICIENT_STOCK", "productId": "..." }` · `503` inventory contention (retryable) · `500` `{ "error": "INTERNAL_ERROR", "requestId" }` |
| `GET /orders/:id` | `200` order · `404` |

The server sets `orderId` (`crypto.randomUUID()`), timestamps, unit prices (from inventory), totals (integer cents), and `status: INVENTORY_RESERVED`. Clients can't send any of them. Every response carries an `X-Request-Id`, and every log line for the request includes `requestId` (plus `orderId` once one exists).

---

## Project structure

```
event-driven-order-engine/
├── docker-compose.yml            # LocalStack (SQS, DynamoDB) + init hook
├── .env.example                  # Configuration defaults
├── package.json / tsconfig*.json # Scripts; strict TS (tsconfig.build.json emits src/ to dist/)
├── vitest.config.ts              # "unit" and "integration" test projects
├── scripts/
│   ├── localstack-init.sh        # Idempotent table/queue creation inside LocalStack
│   ├── seed.ts                   # npm run seed (LocalStack only)
│   └── seedData.ts               # Sample products + seedInventory(), shared with tests
├── src/
│   ├── app.ts                    # createApp(): routes, request context, central error mapping
│   ├── server.ts                 # Wires config, clients, repositories; listens on PORT
│   ├── config.ts                 # Env + .env loading, LocalStack vs real AWS
│   ├── logger.ts                 # Pino
│   ├── errors.ts                 # Typed domain errors
│   ├── aws/clients.ts            # Document Clients (default retries / maxAttempts: 1)
│   ├── domain/orderMath.ts       # Duplicate aggregation, limits, overflow-safe totals
│   ├── repositories/
│   │   ├── inventory.ts          # getPrices, reserve, release (guarded updates / transactions)
│   │   ├── orders.ts             # create (conditional put), get (optionally consistent)
│   │   └── dynamoErrors.ts       # Definite vs ambiguous write-failure classification
│   ├── services/orderService.ts  # Reserve -> write -> compensate / reconcile policy
│   ├── events/publisher.ts       # OrderEventsPublisher (no-op until milestone 2)
│   └── types/index.ts            # Zod schemas: orders, inventory, events
└── test/
    ├── unit/                     # No external dependencies
    └── integration/              # LocalStack: isolated tables per test file
```

---

## Roadmap

- **Milestone 2: events.** Publish `ORDER_CREATED` to SQS through a **transactional outbox** (order and outbox record written in one transaction), and add an SQS **worker** that consumes it.
- **Saga.** Payment and fulfillment steps with compensating actions (release inventory on payment failure, `CANCELLED` status).
- **Dead-letter queue** for poison messages, with redrive.
- **Idempotency keys** on `POST /orders`, so a client retry after a timeout doesn't reserve twice. Idempotent worker processing.
- **Reconciliation job** that finds reservations without a matching order (the `reconcile: true` log entries) and releases them.
- Price snapshot inside the reservation transaction (today, a price change between lookup and reservation is accepted).

---

## License

[MIT](LICENSE)
