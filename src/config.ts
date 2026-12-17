import { existsSync } from 'node:fs';
import { resolve } from 'node:path';
import { z } from 'zod';

/**
 * Configuration is read from process.env. If a `.env` file exists in the current working
 * directory (the repo root when using the npm scripts), it is loaded first with Node's
 * native `process.loadEnvFile` (Node >= 20.12). Variables already set in the environment
 * take precedence over values in `.env`.
 *
 * Endpoint selection:
 *   - AWS_ENDPOINT unset            -> LocalStack at http://localhost:4566 (default)
 *   - AWS_ENDPOINT=<url>            -> that endpoint
 *   - AWS_ENDPOINT=aws              -> real AWS: no endpoint override, default credential chain
 *
 * Dummy `test` credentials are used only when the endpoint host is recognized as local
 * LocalStack (localhost, 127.0.0.1, ::1, localstack). Any other endpoint uses the SDK's
 * default credential provider chain.
 */

export const REAL_AWS_SENTINEL = 'aws';
const LOCAL_HOSTS = new Set(['localhost', '127.0.0.1', '::1', '[::1]', 'localstack']);

let envFileLoaded = false;
/** Loads `.env` into process.env once per process, if the file exists; existing variables win. */
export function loadEnvFile(path = resolve(process.cwd(), '.env')): void {
  if (envFileLoaded) return;
  envFileLoaded = true;
  if (existsSync(path)) process.loadEnvFile(path);
}

/** Defaults shared with OrderService, so a caller that omits them gets the same values. */
export const DEFAULT_RESERVATION_TIMEOUT_MS = 900_000;
export const DEFAULT_RECONCILE_SHARDS = 4;
const MAX_TIMEOUT_MS = 7 * 24 * 3_600_000;

const EnvSchema = z.object({
  AWS_ENDPOINT: z.string().trim().default('http://localhost:4566'),
  AWS_REGION: z.string().trim().min(1).default('us-east-1'),
  INVENTORY_TABLE: z.string().trim().min(1).default('Inventory'),
  ORDERS_TABLE: z.string().trim().min(1).default('Orders'),
  OUTBOX_TABLE: z.string().trim().min(1).default('Outbox'),
  IDEMPOTENCY_TABLE: z.string().trim().min(1).default('IdempotencyKeys'),
  PROCESSED_EVENTS_TABLE: z.string().trim().min(1).default('ProcessedEvents'),
  ORDER_EVENTS_QUEUE: z.string().trim().min(1).default('order-events-queue'),
  ORDER_EVENTS_DLQ: z.string().trim().min(1).default('order-events-dlq'),
  /** Pending outbox records are spread over this many GSI partitions to avoid one hot key. */
  OUTBOX_PENDING_SHARDS: z.coerce.number().int().min(1).max(64).default(4),
  IDEMPOTENCY_TTL_HOURS: z.coerce.number().int().min(1).max(24 * 30).default(24),
  /** Bounded retries (full jitter) for transaction conflicts, in-progress and throttling. */
  TX_MAX_ATTEMPTS: z.coerce.number().int().min(1).max(20).default(8),
  TX_BASE_DELAY_MS: z.coerce.number().int().min(1).max(5_000).default(25),
  TX_MAX_DELAY_MS: z.coerce.number().int().min(1).max(30_000).default(1_000),
  /** Relay: idle sleep between empty polls, and the GSI query page size. */
  RELAY_POLL_INTERVAL_MS: z.coerce.number().int().min(10).max(60_000).default(1_000),
  RELAY_PAGE_SIZE: z.coerce.number().int().min(1).max(1_000).default(100),
  /** Worker long poll. Must finish well inside SQS_REQUEST_TIMEOUT_MS (checked below). */
  WORKER_WAIT_TIME_SECONDS: z.coerce.number().int().min(0).max(20).default(10),
  WORKER_MAX_MESSAGES: z.coerce.number().int().min(1).max(10).default(10),
  /** Visibility granted per receive; extended by a heartbeat while a message is being processed. */
  WORKER_VISIBILITY_TIMEOUT_SECONDS: z.coerce.number().int().min(1).max(43_200).default(30),
  /** Delay before a transient payment failure is retried (via ChangeMessageVisibility). */
  WORKER_RETRY_DELAY_SECONDS: z.coerce.number().int().min(0).max(43_200).default(5),
  /** Upper bound on one message's processing; the heartbeat stops extending after this. */
  WORKER_MAX_PROCESSING_SECONDS: z.coerce.number().int().min(1).max(43_200).default(120),
  SQS_REQUEST_TIMEOUT_MS: z.coerce.number().int().min(1_000).max(120_000).default(30_000),
  /** Simulated gateway: amounts above this are declined. */
  PAYMENT_DECLINE_ABOVE_CENTS: z.coerce.number().int().min(0).max(Number.MAX_SAFE_INTEGER).default(100_000),
  PORT: z.coerce.number().int().min(0).max(65535).default(3000),
  DYNAMODB_REQUEST_TIMEOUT_MS: z.coerce.number().int().min(100).max(120_000).default(10_000),
  /** Includes time queued for one of the client's 50 sockets, not only the TCP connect (see clients.ts). */
  DYNAMODB_CONNECTION_TIMEOUT_MS: z.coerce.number().int().min(100).max(120_000).default(10_000),
  LOG_LEVEL: z.enum(['fatal', 'error', 'warn', 'info', 'debug', 'trace', 'silent']).default('info'),
  /** Simulated provider's own attempt store, shared by the worker and the reconciler. */
  PAYMENT_ATTEMPTS_TABLE: z.string().trim().min(1).default('PaymentAttempts'),
  /** ORDER_CANCELLED events (no consumer yet); the payment worker never reads it. */
  ORDER_LIFECYCLE_QUEUE: z.string().trim().min(1).default('order-lifecycle-events'),
  /** An INVENTORY_RESERVED order not claimed for payment by createdAt + this is cancelled. */
  RESERVATION_TIMEOUT_MS: z.coerce.number().int().min(1_000).max(MAX_TIMEOUT_MS).default(DEFAULT_RESERVATION_TIMEOUT_MS),
  /** A PAYMENT_PENDING order is checked against the provider this long after it was claimed. */
  PAYMENT_PENDING_TIMEOUT_MS: z.coerce.number().int().min(1_000).max(MAX_TIMEOUT_MS).default(1_800_000),
  /** Simulated provider: an IN_FLIGHT attempt older than this can no longer charge and may be voided. */
  PAYMENT_ATTEMPT_WINDOW_MS: z.coerce.number().int().min(100).max(86_400_000).default(60_000),
  /** Reconciler: sleep between passes, and candidates per shard per pass. */
  RECONCILER_INTERVAL_MS: z.coerce.number().int().min(100).max(3_600_000).default(30_000),
  RECONCILER_BATCH_SIZE: z.coerce.number().int().min(1).max(100).default(25),
  /** Live orders are spread over this many ReconcileByDeadline partitions (R#0..R#n-1). */
  RECONCILE_SHARDS: z.coerce.number().int().min(1).max(64).default(DEFAULT_RECONCILE_SHARDS),
});

/** Validated runtime configuration shared by the API and the background processes. */
export interface AppConfig {
  /** Undefined means "use real AWS endpoints". */
  readonly endpoint: string | undefined;
  /** True only when the endpoint is a recognized local LocalStack host. */
  readonly isLocalStack: boolean;
  readonly region: string;
  readonly inventoryTable: string;
  readonly ordersTable: string;
  readonly outboxTable: string;
  readonly idempotencyTable: string;
  readonly processedEventsTable: string;
  readonly orderEventsQueue: string;
  readonly orderEventsDlq: string;
  readonly relay: { readonly pollIntervalMs: number; readonly pageSize: number };
  readonly worker: WorkerSettings;
  readonly sqsRequestTimeoutMs: number;
  readonly paymentDeclineAboveCents: number;
  readonly outboxPendingShards: number;
  readonly idempotencyTtlSeconds: number;
  readonly txRetry: TxRetryPolicy;
  readonly port: number;
  /** Per-attempt socket timeout for DynamoDB calls. A timed-out write is treated as ambiguous. */
  readonly dynamoRequestTimeoutMs: number;
  /** Time allowed to obtain a connected socket, including the wait for a free pooled socket. */
  readonly dynamoConnectionTimeoutMs: number;
  readonly logLevel: z.infer<typeof EnvSchema>['LOG_LEVEL'];
  readonly paymentAttemptsTable: string;
  readonly orderLifecycleQueue: string;
  /** Simulated provider: age after which an unfinished attempt is dead and can be voided. */
  readonly paymentAttemptWindowMs: number;
  readonly reconciliation: ReconciliationSettings;
}

/** Reservation and payment deadlines, plus the reconciler's shard count, pass interval and batch size. */
export interface ReconciliationSettings {
  readonly reservationTimeoutMs: number;
  readonly paymentPendingTimeoutMs: number;
  readonly shards: number;
  readonly intervalMs: number;
  readonly batchSize: number;
}

/** SQS receive, visibility and retry settings for the payment worker. */
export interface WorkerSettings {
  readonly waitTimeSeconds: number;
  readonly maxMessages: number;
  readonly visibilityTimeoutSeconds: number;
  readonly retryDelaySeconds: number;
  readonly maxProcessingSeconds: number;
}

/** Bounded retry budget and backoff range for DynamoDB transactions. */
export interface TxRetryPolicy {
  readonly maxAttempts: number;
  readonly baseDelayMs: number;
  readonly maxDelayMs: number;
}

/** Whether the endpoint's host is a local LocalStack host, the only case that gets dummy credentials. */
export function isLocalStackEndpoint(endpoint: string | undefined): boolean {
  if (endpoint === undefined) return false;
  try {
    return LOCAL_HOSTS.has(new URL(endpoint).hostname);
  } catch {
    return false;
  }
}

/**
 * Validates `env` and builds AppConfig, rejecting timeout combinations that would break the
 * worker's long poll or let the reconciler act on a payment the worker may still be processing.
 */
export function parseConfig(env: NodeJS.ProcessEnv): AppConfig {
  const parsed = EnvSchema.parse({
    ...env,
    // Treat empty strings as unset so `KEY=` in .env falls back to the default.
    AWS_ENDPOINT: env['AWS_ENDPOINT'] || undefined,
    AWS_REGION: env['AWS_REGION'] || undefined,
    PORT: env['PORT'] || undefined,
    DYNAMODB_REQUEST_TIMEOUT_MS: env['DYNAMODB_REQUEST_TIMEOUT_MS'] || undefined,
    DYNAMODB_CONNECTION_TIMEOUT_MS: env['DYNAMODB_CONNECTION_TIMEOUT_MS'] || undefined,
  });

  // A long poll that outlives the HTTP request timeout would be reported as a failure.
  if (parsed.WORKER_WAIT_TIME_SECONDS * 1000 + 5_000 > parsed.SQS_REQUEST_TIMEOUT_MS) {
    throw new Error(
      `WORKER_WAIT_TIME_SECONDS (${parsed.WORKER_WAIT_TIME_SECONDS}s) + 5s must fit within SQS_REQUEST_TIMEOUT_MS (${parsed.SQS_REQUEST_TIMEOUT_MS}ms)`,
    );
  }

  // The reconciler must not look at a payment while the worker may still be processing it, and the
  // provider must be able to void an unfinished attempt by the time the reconciler asks.
  if (parsed.PAYMENT_PENDING_TIMEOUT_MS <= parsed.WORKER_MAX_PROCESSING_SECONDS * 1000) {
    throw new Error(
      `PAYMENT_PENDING_TIMEOUT_MS (${parsed.PAYMENT_PENDING_TIMEOUT_MS}ms) must exceed WORKER_MAX_PROCESSING_SECONDS (${parsed.WORKER_MAX_PROCESSING_SECONDS}s)`,
    );
  }
  if (parsed.PAYMENT_PENDING_TIMEOUT_MS <= parsed.PAYMENT_ATTEMPT_WINDOW_MS) {
    throw new Error(
      `PAYMENT_PENDING_TIMEOUT_MS (${parsed.PAYMENT_PENDING_TIMEOUT_MS}ms) must exceed PAYMENT_ATTEMPT_WINDOW_MS (${parsed.PAYMENT_ATTEMPT_WINDOW_MS}ms)`,
    );
  }

  let endpoint: string | undefined;
  if (parsed.AWS_ENDPOINT.toLowerCase() === REAL_AWS_SENTINEL) {
    endpoint = undefined;
  } else {
    try {
      endpoint = new URL(parsed.AWS_ENDPOINT).toString().replace(/\/$/, '');
    } catch {
      throw new Error(
        `AWS_ENDPOINT must be a URL or "${REAL_AWS_SENTINEL}" (got "${parsed.AWS_ENDPOINT}")`,
      );
    }
  }

  return {
    endpoint,
    isLocalStack: isLocalStackEndpoint(endpoint),
    region: parsed.AWS_REGION,
    inventoryTable: parsed.INVENTORY_TABLE,
    ordersTable: parsed.ORDERS_TABLE,
    outboxTable: parsed.OUTBOX_TABLE,
    idempotencyTable: parsed.IDEMPOTENCY_TABLE,
    processedEventsTable: parsed.PROCESSED_EVENTS_TABLE,
    orderEventsQueue: parsed.ORDER_EVENTS_QUEUE,
    orderEventsDlq: parsed.ORDER_EVENTS_DLQ,
    relay: { pollIntervalMs: parsed.RELAY_POLL_INTERVAL_MS, pageSize: parsed.RELAY_PAGE_SIZE },
    worker: {
      waitTimeSeconds: parsed.WORKER_WAIT_TIME_SECONDS,
      maxMessages: parsed.WORKER_MAX_MESSAGES,
      visibilityTimeoutSeconds: parsed.WORKER_VISIBILITY_TIMEOUT_SECONDS,
      retryDelaySeconds: parsed.WORKER_RETRY_DELAY_SECONDS,
      maxProcessingSeconds: parsed.WORKER_MAX_PROCESSING_SECONDS,
    },
    sqsRequestTimeoutMs: parsed.SQS_REQUEST_TIMEOUT_MS,
    paymentDeclineAboveCents: parsed.PAYMENT_DECLINE_ABOVE_CENTS,
    outboxPendingShards: parsed.OUTBOX_PENDING_SHARDS,
    idempotencyTtlSeconds: parsed.IDEMPOTENCY_TTL_HOURS * 3600,
    txRetry: {
      maxAttempts: parsed.TX_MAX_ATTEMPTS,
      baseDelayMs: parsed.TX_BASE_DELAY_MS,
      maxDelayMs: parsed.TX_MAX_DELAY_MS,
    },
    port: parsed.PORT,
    dynamoRequestTimeoutMs: parsed.DYNAMODB_REQUEST_TIMEOUT_MS,
    dynamoConnectionTimeoutMs: parsed.DYNAMODB_CONNECTION_TIMEOUT_MS,
    logLevel: parsed.LOG_LEVEL,
    paymentAttemptsTable: parsed.PAYMENT_ATTEMPTS_TABLE,
    orderLifecycleQueue: parsed.ORDER_LIFECYCLE_QUEUE,
    paymentAttemptWindowMs: parsed.PAYMENT_ATTEMPT_WINDOW_MS,
    reconciliation: {
      reservationTimeoutMs: parsed.RESERVATION_TIMEOUT_MS,
      paymentPendingTimeoutMs: parsed.PAYMENT_PENDING_TIMEOUT_MS,
      shards: parsed.RECONCILE_SHARDS,
      intervalMs: parsed.RECONCILER_INTERVAL_MS,
      batchSize: parsed.RECONCILER_BATCH_SIZE,
    },
  };
}

/** Reads `.env` (if present) and process.env into a validated AppConfig. */
export function loadConfig(): AppConfig {
  loadEnvFile();
  return parseConfig(process.env);
}
