# Design

How the order engine works inside: the order lifecycle, the creation transaction, events, the payment worker, the reconciler, and the reasoning behind each choice. For setup, configuration and CI, see [OPERATIONS.md](OPERATIONS.md). For what is tested and the current measurements, see the [README](../README.md).

- [Order lifecycle](#order-lifecycle)
- [How the no-oversell design works](#how-the-no-oversell-design-works)
- [Order creation: one transaction](#order-creation-one-transaction)
- [Idempotency keys](#idempotency-keys)
- [Events: outbox, relay and delivery guarantees](#events-outbox-relay-and-delivery-guarantees)
- [Payment worker (saga step)](#payment-worker-saga-step)
- [Reservation timeouts and reconciliation](#reservation-timeouts-and-reconciliation): expired reservations and the `PAYMENT_PENDING` lookup / void flow
  - [Backfill and sharding](#backfill-and-sharding)
  - [Deploy order](#deploy-order)
- [Tables and queues](#tables-and-queues)
- [API](#api)
- [Design decisions and tradeoffs](#design-decisions-and-tradeoffs)
- [Roadmap](#roadmap)

## Order lifecycle

```mermaid
stateDiagram-v2
  [*] --> INVENTORY_RESERVED: POST /orders, one transaction
  INVENTORY_RESERVED --> PAYMENT_PENDING: worker claims it before the deadline
  INVENTORY_RESERVED --> CANCELLED: deadline passed, never claimed (RESERVATION_EXPIRED)
  PAYMENT_PENDING --> PAID: approved, stock stays reserved
  PAYMENT_PENDING --> CANCELLED: declined, or the provider voided the attempt
  PAID --> [*]
  CANCELLED --> [*]
```

Every move into `CANCELLED` releases the order's stock once and writes one `ORDER_CANCELLED` event, in the same transaction. An expired reservation is cancelled by the reconciler, or by the worker when its claim is refused. Payment cancellations carry the provider's reason (`PAYMENT_DECLINED`, `PAYMENT_VOIDED`, ...).

| Transition | Owner | Condition on the Orders item |
|---|---|---|
| (new) → `INVENTORY_RESERVED` | API | `attribute_not_exists(orderId)` |
| `INVENTORY_RESERVED` → `PAYMENT_PENDING` | worker | `#s = :reserved AND (attribute_not_exists(reservationExpiresAt) OR reservationExpiresAt > :now)` |
| `INVENTORY_RESERVED` → `CANCELLED` | reconciler, or the worker when its claim is refused | `#s = :reserved AND reservationExpiresAt <= :now` |
| `PAYMENT_PENDING` → `PAID` | worker (charge approved) or reconciler (provider says approved) | `#s = :pending` |
| `PAYMENT_PENDING` → `CANCELLED` | worker (declined) or reconciler (declined, or a confirmed void) | `#s = :pending` |

Everything else is forbidden, including the old direct `INVENTORY_RESERVED → PAID` and any move out of `CANCELLED` ([`src/domain/orderLifecycle.ts`](../src/domain/orderLifecycle.ts), tested pair by pair). Because every transition conditions on the current status, exactly one of two racing writers wins and the loser writes nothing. Stock is released only by the transitions into `CANCELLED`, in the same transaction as the status change, so it is released at most once. `GET /orders/:id` shows the current status, plus `paidAt`/`paymentReference` or `cancelledAt`/`cancelReason`; the reconciliation fields (`reservationExpiresAt`, `reconcileShard`, `reconcileAt`, `paymentClaimedAt`) stay internal.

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

## Events: outbox, relay and delivery guarantees

**Message format** (SQS body, JSON):

```json
{ "eventId": "<uuid>", "eventType": "ORDER_CREATED", "orderId": "<uuid>", "occurredAt": "<ISO-8601>",
  "schemaVersion": 1, "payload": { "orderId": "...", "customerId": "...", "totalAmountCents": 3998, "items": [ ... ] } }
```

**Relay** (`npm run relay`, [`src/relay/outboxRelay.ts`](../src/relay/outboxRelay.ts)):
- A pending outbox record carries `pendingShard` (`P#0`…`P#3`, a hash of `eventId`), so only pending records appear in the sparse GSI `PendingByShard` (`pendingShard` + `occurredAt`).
- The relay queries each shard with pagination and sends batches of at most 10.
- For each entry SQS lists as **successful**, it runs `REMOVE pendingShard SET publishedAt` with the condition `attribute_exists(pendingShard)`. Failed entries stay pending and are retried on the next pass.

**Guarantees:**
- **Atomic intent:** an event exists if and only if its order exists (same transaction).
- **At-least-once publication.** A relay crash between send and clear, or an eventually consistent index read, can send an event twice. The `eventId` is the same every time.
- **Effectively-once processing.** The worker records each `eventId` in `ProcessedEvents` in the same transaction as the state change, and checks it before doing any work.
- **No ordering guarantee** across events. Not needed today: there is one event per order.

## Payment worker (saga step)

`npm run worker` ([`src/worker/paymentWorker.ts`](../src/worker/paymentWorker.ts)) long-polls `order-events-queue` (up to 10 messages, `WaitTimeSeconds` 10, which fits inside the 30 s SQS request timeout) and, for each message:

1. **Validates** the body with zod. An invalid body, an unknown `eventType` or an unknown `schemaVersion` is logged and **left unacked**, so SQS redrives it to the DLQ. A valid `ORDER_CANCELLED` (which belongs on `order-lifecycle-events`, for example from an older relay during a rollout) is acked as `ignored`, never dead-lettered. `payload.items` longer than 97 is rejected before any item is validated, and the logged reason is capped at a few issues and a bounded length.
2. **Deduplicates:** a consistent read of `ProcessedEvents[eventId]`. If the event is already there, the worker acks and stops; the gateway is never called.
3. **Loads the order** with a consistent read. The persisted order is the source of truth for amount, customer and lines. Then:
   - **`INVENTORY_RESERVED`:** claims it (`→ PAYMENT_PENDING`, a conditional update). The claim is refused once the reservation deadline has passed; the worker then cancels the expired reservation itself (`expired`) and acks.
   - **`PAYMENT_PENDING`:** an earlier delivery claimed it and its outcome is not recorded yet. This is **not** stale: the worker resumes at step 4 with the same key.
   - **`PAID` or `CANCELLED`:** acks (`stale`) without charging or writing.
4. **Charges** through `PaymentGateway`, with idempotency key `order-<orderId>`. A redelivery gets the original outcome back. A key the reconciler voided is declined with `PAYMENT_VOIDED` without charging.
5. **Commits** one transaction (see [`src/repositories/saga.ts`](../src/repositories/saga.ts)):
   - **Approved:** `Put ProcessedEvents` (`attribute_not_exists(eventId)`) and `PAYMENT_PENDING → PAID` with `paidAt` and `paymentReference`.
   - **Declined:** `Put ProcessedEvents`, `PAYMENT_PENDING → CANCELLED` with `cancelReason`, for each line `reserved -= q, available += q` (guarded `reserved >= q`), and an `ORDER_CANCELLED` outbox event. That is at most 100 actions, exactly the limit at 97 products. The release commits only together with the status change and the event record, so stock is never released twice.
   - Both moves remove the order from the reconciliation index. If the reconciler moved the order first, the condition fails and the worker acks (`stale`).
6. **Deletes the message only after a committed outcome**, or after confirming one was already committed.

| Failure | Behaviour |
|---|---|
| Duplicate delivery (sequential or concurrent) | No second effect. The `ProcessedEvents` or status condition fails, and the message is acked. |
| Transient payment error | Not deleted. Visibility is set to `WORKER_RETRY_DELAY_SECONDS`, and the retry uses the same payment key. |
| Payment succeeded, saga write failed (contention, error) | Not deleted. On redelivery the gateway receives the **same key** and returns the same outcome and reference: one payment effect, one transition. **A real provider must honour idempotency keys** for this to hold. That is an assumption about the provider; no real provider was tested. |
| Saga write ambiguous (timeout) | Consistent read of `ProcessedEvents`. The message is deleted only if the commit is visible; otherwise it is left for redelivery. |
| Slow processing | A heartbeat extends visibility every `visibility/2` seconds, for at most `WORKER_MAX_PROCESSING_SECONDS`. After that, a stuck message becomes visible again. The heartbeat is not covered by any test. |
| Poison message | Received 5 times, then moved to `order-events-dlq` by SQS. **Redrive changes no order state and releases no stock.** If the order was never claimed, the reconciler cancels it at its reservation deadline. |
| Crash after the claim | The order is `PAYMENT_PENDING`. Redelivery resumes with the same key. If none comes, the reconciler resolves it from the provider's outcome (see below). |

The `SimulatedPaymentGateway` is deterministic:
- it declines when `totalAmountCents > PAYMENT_DECLINE_ABOVE_CENTS` or `customerId` starts with `decline-`;
- for `flaky-` customers it throws a transient error on the **first delivery** (`ApproximateReceiveCount == 1`), so the behaviour survives a worker restart;
- otherwise it approves, with reference `sim_<sha256(key)>`, and remembers each key's outcome the way a real provider would.

Logs for each event include `eventId`, `orderId` and `receiveCount`.

## Reservation timeouts and reconciliation

`npm run reconciler` ([`src/reconciler/reconciler.ts`](../src/reconciler/reconciler.ts)) makes sure no order stays `INVENTORY_RESERVED` or `PAYMENT_PENDING` forever: an event in the DLQ, a worker that is down, or a stuck relay. Every `RECONCILER_INTERVAL_MS` (default 30 s) it:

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
   - **Several instances:** overlapping reconcilers are designed to be safe, because every write is conditional on the current status. This is untested: no test runs two reconcilers at once.

**The payment provider stand-in.** `SimulatedPaymentGateway` records one attempt per key (`IN_FLIGHT`, then `APPROVED` or `DECLINED`) in the `PaymentAttempts` table, so the worker and reconciler processes see the same outcomes across restarts.
- Finalizing requires `IN_FLIGHT`.
- Voiding requires "no attempt, or `IN_FLIGHT` older than the window".
- Both are conditional writes, so a void and a late finalize can never both win.

**Late events.** A worker message for an order the reconciler already cancelled is acked as `stale`, with no charge and no write. Each `ORDER_CANCELLED` event has an id derived from the orderId, so a retry cannot add a second one.

### Backfill and sharding

**Orders from earlier milestones** have no deadline. The worker can still claim them, and its claim puts them in the index. To give still-reserved ones a deadline, run the one-off backfill:
- `npm run backfill:reservation-deadlines -- --dry-run`, then without `--dry-run`.
- It scans Orders once; that is acceptable for a migration, but the reconciler itself never scans.
- Its updates are conditional, so it is safe to re-run.
- Orders whose deadline has already passed become due immediately.

**The shard count is fixed once orders exist.** Each live order keeps the `reconcileShard` it was written with, and the reconciler queries only `R#0` to `R#<RECONCILE_SHARDS - 1>`. Lowering the count strands orders in the shards it drops, where no pass finds them. The backfill doesn't help, because it only touches orders that have no shard yet. Choose `RECONCILE_SHARDS` before the first order is created and leave it.

### Deploy order

Upgrade the workers to Milestone 3 before you enable the reconciler.
- **Why:** a Milestone 2 worker charges an `INVENTORY_RESERVED` order without claiming it first. A reconciler running next to it can cancel that order and release its stock while the charge is in flight. The worker's later `PAID` write then fails its condition, and the customer has been charged for a cancelled order.
- **Order:**
  1. Run the init hook, which adds the index, the `PaymentAttempts` table and the lifecycle queue.
  2. Deploy the Milestone 3 relay, so `ORDER_CANCELLED` goes to `order-lifecycle-events`.
  3. Deploy the Milestone 3 workers, and make sure no Milestone 2 worker is still consuming.
  4. Run the backfill.
  5. Start `npm run reconciler`.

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

## Design decisions and tradeoffs

**Single transaction, not reserve-then-compensate.** Milestone 1 reserved stock first, then wrote the order and released the stock if that write failed. It worked, but an ambiguous failure could strand stock, and the compensation path was the most complex code in the service. Folding the reservation, the order, the outbox event and the idempotency claim into one `TransactWriteItems` removes partial states entirely: there is nothing to compensate, and unknown outcomes are all-or-nothing. The costs:
- **The 100-action limit.** Three actions are fixed, so an order can hold at most **97 distinct products**. That is fine for a storefront cart; larger orders would need splitting.
- **Contention.** Transactions on a hot item can be cancelled with `TransactionConflict`. They are retried with bounded, jittered backoff and never reported as out-of-stock.

LocalStack never produced conflicts in testing, so that path is unit-tested only (see [Known limits](../README.md#known-limits)).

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
