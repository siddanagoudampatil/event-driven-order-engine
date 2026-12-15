# Operations

Running, configuring and verifying the order engine locally. For how it works, see [DESIGN.md](DESIGN.md). The quick start is in the [README](../README.md#quick-start).

- [Local setup](#local-setup)
- [Testing](#testing)
- [Continuous integration](#continuous-integration)
- [Isolated LocalStack (for verification)](#isolated-localstack-for-verification)
- [Import paths](#import-paths)
- [Configuration](#configuration)
- [Connection timeout under load](#connection-timeout-under-load)
- [Project structure](#project-structure)
- [Dependencies and security](#dependencies-and-security)

## Local setup

Prerequisites: **Node.js `^20.19.0 || ^22.12.0 || >=24.0.0`** and **Docker** with Compose.

The Node range is set by the test toolchain:
- Vite 8, which Vitest 4 installs, requires `^20.19.0 || >=22.12.0`.
- Vitest 4 requires `^20.0.0 || ^22.0.0 || >=24.0.0`.

The application itself needs only Node >= 20.12, for `process.loadEnvFile`.

If your LocalStack container was created before milestone 3, restart it so the init hook adds the new index, table and queue: `docker compose restart`. The hook upgrades the Orders table in place. A container created before milestone 2 needs recreating: `docker compose down && docker compose up -d && npm run seed`. LocalStack keeps data in memory here, so **removing the container discards all of its tables, queues and orders**.

`npm run build` compiles `src/` to `dist/`, and `npm start` runs the built API. The relay, worker and reconciler handle SIGINT/SIGTERM by finishing the in-flight batch (the worker also waits for its current long poll, at most `WORKER_WAIT_TIME_SECONDS`) and then exiting. This was checked by hand, not by an automated test. Logs are JSON (Pino); pipe them through `npx pino-pretty` to read them.

## Testing

Integration tests create uniquely named tables and queues per test file and delete them afterwards, so they don't touch the resources `npm run seed` uses. If LocalStack is **unreachable**, the integration suite is skipped with a banner; with `REQUIRE_LOCALSTACK=1` (as in [CI](#continuous-integration)) that is a failure instead. If it is reachable and anything fails, the run fails.

Vitest 4 switches to a minimal reporter (summary and failures only) when it detects an AI coding agent in the environment. In that case, run `npm test -- --reporter=default` to see per-file results and the diagnostics the concurrency and saga tests print.

The CI-equivalent run, with the no-skip check, is under [Continuous integration](#continuous-integration). Coverage and the load test are described in the README's [Measurements](../README.md#measurements-on-localstack-local-laptop).

## Continuous integration

[`.github/workflows/ci.yml`](../.github/workflows/ci.yml) runs on every pull request to `main` and every push to `main`.

- **Node matrix:** Ubuntu with Node `20.19.0` (the lowest version `engines` allows) and `24.x`. Both versions always report results (`fail-fast: false`).
- **Steps:** `npm ci`, `npm audit --audit-level=high` (a high or critical advisory fails the job), typecheck, build, then the full test suite.
- **LocalStack integration tests:**
  - LocalStack 4.4.0 runs in the job with `docker run`, under its own name and port (4577), with the same read-only init hook as `docker-compose.yml`.
  - [`scripts/ci/wait-for-localstack.sh`](../scripts/ci/wait-for-localstack.sh) waits, with a deadline, until the hook reports success, DynamoDB and SQS respond, the six tables from `.env.example` are ACTIVE, the Orders `ReconcileByDeadline` index is ACTIVE, and the three queues from `.env.example` exist.
  - LocalStack's logs are printed on failure, and the container is always removed.
  - No AWS account or secrets are used.
- **No skipped tests:**
  - `REQUIRE_LOCALSTACK=1` turns an unreachable LocalStack into a failure instead of a skip.
  - [`scripts/ci/check-vitest-report.mjs`](../scripts/ci/check-vitest-report.mjs) then reads Vitest's JSON report. It fails if any test was skipped, if any test file under `test/` is missing, or if an integration file ran no tests. It also prints a per-project summary to the job log and the run summary.

  This needs a separate check because Vitest itself reports success when tests were skipped.

To run the same checks locally, start an isolated LocalStack as below, then:

```bash
scripts/ci/wait-for-localstack.sh oe_fresh_localstack http://localhost:4588
AWS_ENDPOINT=http://localhost:4588 REQUIRE_LOCALSTACK=1 \
  npm test -- --reporter=default --reporter=json --outputFile.json=vitest-report.json
node scripts/ci/check-vitest-report.mjs vitest-report.json
```

## Isolated LocalStack (for verification)

`docker compose up -d` always uses the container name `order_engine_localstack` and port 4566. To verify without touching that instance or its data, start a separate container with the same image, services and init hook on another port. Run these from the repository root:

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

Every command above affects only `oe_fresh_localstack` on port 4588, as long as `AWS_ENDPOINT` is set in that shell. The `docker compose` commands in the [README quick start](../README.md#quick-start) act on `order_engine_localstack` instead.

## Import paths

Modules in another folder are imported through `package.json` [`imports`](https://nodejs.org/api/packages.html#subpath-imports) aliases, never with `../`. Same-folder imports keep `./`.

| Alias | `source` condition | Default (plain `node`) |
|---|---|---|
| `#src/*` (and `#src/types`) | `src/*.ts` | `dist/*.js` |
| `#test/*` | `test/*.ts` | none: test code only |
| `#scripts/*` | `scripts/*.ts` | none: script code only |

Only tools that run TypeScript opt in to the `source` condition:
- TypeScript: `customConditions`. This needs `module`/`moduleResolution` `node16`. The package has no `"type"`, so the output is still CommonJS.
- tsx: the `dev`, `seed`, `relay`, `worker`, `reconciler`, `backfill:reservation-deadlines` and `loadtest` scripts pass `--conditions=source`. `check:imports` and the coverage summary run without it; they don't import `#src/*`.
- Vitest: `vitest.config.mts` sets [`ssr.resolve.conditions`](https://vite.dev/config/ssr-options#ssr-resolve-conditions) for the test files. Vitest loads `globalSetup` in a separate environment that no documented resolve option reaches. So `test/integration/globalSetup.ts` imports `../../src/config` with a relative path. That is the guard's one named exception.

`npm start` and `node dist/...` use the default target, so the build runs with plain Node. Running a `.ts` file with tsx outside the npm scripts needs `--conditions=source` too.

`npm run check:imports` ([`scripts/importGuard.ts`](../scripts/importGuard.ts)) parses every file in `src/`, `test/` and `scripts/` with the TypeScript parser. It fails, listing each file, line and specifier, on:
- any parent-relative module specifier, in imports, re-exports, `import()`, `require()` or `vi.mock()`. The only exception is `../../src/config` in `test/integration/globalSetup.ts`;
- `src/` importing `#test/*` or `#scripts/*`;
- a `#` alias anywhere in the modules that exception imports.

Comments and filesystem paths are ignored. A unit test runs the same check, so `npm test` and CI enforce it too.

## Configuration

All configuration goes through [`src/config.ts`](../src/config.ts) (zod-validated). See [`.env.example`](../.env.example) for every variable and its default. A `.env` file is loaded with Node's `process.loadEnvFile`, and shell variables take precedence.

| Variable | Default | Notes |
|---|---|---|
| `AWS_ENDPOINT` | `http://localhost:4566` | Set to `aws` to point the clients at **real AWS** with the default credential chain. Untested: no run against real AWS is recorded |
| `INVENTORY_TABLE`, `ORDERS_TABLE`, `OUTBOX_TABLE`, `IDEMPOTENCY_TABLE`, `PROCESSED_EVENTS_TABLE`, `PAYMENT_ATTEMPTS_TABLE` | `Inventory`, `Orders`, `Outbox`, `IdempotencyKeys`, `ProcessedEvents`, `PaymentAttempts` | Match `scripts/localstack-init.sh` |
| `ORDER_EVENTS_QUEUE`, `ORDER_EVENTS_DLQ`, `ORDER_LIFECYCLE_QUEUE` | `order-events-queue`, `order-events-dlq`, `order-lifecycle-events` | |
| `RESERVATION_TIMEOUT_MS` | `900000` (15 min) | An unclaimed reservation is cancelled after `createdAt +` this. 1 s to 7 days |
| `PAYMENT_PENDING_TIMEOUT_MS` | `1800000` (30 min) | When the reconciler first asks the provider about a claimed order. Must exceed `WORKER_MAX_PROCESSING_SECONDS` and `PAYMENT_ATTEMPT_WINDOW_MS` |
| `PAYMENT_ATTEMPT_WINDOW_MS` | `60000` | Simulated provider: an unfinished attempt older than this can never charge and may be voided. Also the recheck delay |
| `RECONCILER_INTERVAL_MS`, `RECONCILER_BATCH_SIZE`, `RECONCILE_SHARDS` | `30000`, `25`, `4` | The wait after every pass, the page size per shard, and the shard count. The shard count is fixed once orders exist ([why](DESIGN.md#backfill-and-sharding)) |
| `IDEMPOTENCY_TTL_HOURS` | `24` | Logical key lifetime |
| `TX_MAX_ATTEMPTS`, `TX_BASE_DELAY_MS`, `TX_MAX_DELAY_MS` | `8`, `25`, `1000` | Transaction retry budget (full jitter) |
| `OUTBOX_PENDING_SHARDS` | `4` | Partitions of the pending index |
| `RELAY_POLL_INTERVAL_MS`, `RELAY_PAGE_SIZE` | `1000`, `100` | |
| `WORKER_WAIT_TIME_SECONDS`, `WORKER_VISIBILITY_TIMEOUT_SECONDS`, `WORKER_RETRY_DELAY_SECONDS`, `WORKER_MAX_PROCESSING_SECONDS` | `10`, `30`, `5`, `120` | The long poll + 5 s must fit within `SQS_REQUEST_TIMEOUT_MS` (`30000`) |
| `PAYMENT_DECLINE_ABOVE_CENTS` | `100000` | Simulated gateway threshold |
| `PORT`, `DYNAMODB_REQUEST_TIMEOUT_MS`, `LOG_LEVEL` | `3000`, `10000`, `info` | |
| `DYNAMODB_CONNECTION_TIMEOUT_MS` | `10000` | Time to get a connected DynamoDB socket. The AWS SDK also counts the wait for a free socket in the client's 50-socket pool, so under a burst this mostly covers queueing. See [Connection timeout under load](#connection-timeout-under-load). |

Dummy `test` credentials are used **only** when the endpoint host is `localhost`, `127.0.0.1`, `::1` or `localstack`.

## Connection timeout under load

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

## Dependencies and security

**Audit, 2026-12-15** (fresh clone of `5a3d3fc`, npm 11.21.3): `npm audit --audit-level=high` and `npm audit --omit=dev` both reported **0 vulnerabilities**. CI runs `npm audit --audit-level=high` on every pull request and push to `main`, so a high or critical advisory fails the build. Dev-only tooling includes `@vitest/coverage-v8` (pinned to the installed Vitest, 4.1.12) and `autocannon` 9 for the load test. Dev-only tooling includes `@vitest/coverage-v8` (pinned to the installed Vitest, 4.1.12) and `autocannon` 9 for the load test.

**Zod 3 → 4.6.7 ([GHSA-mrhx-c7xc-m3w5](https://github.com/advisories/GHSA-mrhx-c7xc-m3w5)).** Zod 3 recorded one issue for every invalid array element, with no limit. The upgrade fixes that. In addition, request `items` and event `payload.items` are now length-checked before any element is validated, and 400 bodies and worker logs are capped (see [API](DESIGN.md#api)).

Observed results for the tested inputs, where each array was filled with empty objects up to the size limit:

| Tested input | Before (Zod 3.25.76) | After (Zod 4.6.7 + length checks) |
|---|---|---|
| `POST /orders`, ~100 KB body (the JSON limit), 34,066 empty items | 68,133 issues; 8.3 MB of issue JSON in the 400 response; ~23 MB heap | 1 issue (`too_big` on `items`); 400 response under 1 KB; ~2.4 MB heap |
| SQS message, ~256 KiB (the SQS limit), 87,314 empty `payload.items` | 261,942 issues; ~35 MB of issue text; ~90 MB heap | 1 issue; ~5.8 MB heap; the logged reason is capped |

Heap figures are single in-process measurements of the parse step, not load-test results.

**Vitest 3.2.7 → 4.1.12** (dev only) removed the critical tinypool advisories and the @vitest/mocker advisory that the old test runner pulled in. As part of that upgrade, `vitest.config.ts` was renamed to `vitest.config.mts`: Vite 8 warns about ESM syntax in a file it loads as CommonJS. The test discovery, isolation and file-parallelism settings are unchanged.
