/**
 * Shared integration-test harness: per-file LocalStack tables and queues, the real app and
 * processes wired to them, and HTTP helpers.
 */

import { randomUUID } from 'node:crypto';
import type { Server } from 'node:http';
import { connect, type AddressInfo, type Socket } from 'node:net';
import {
  CreateTableCommand,
  DeleteTableCommand,
  DynamoDBClient,
  waitUntilTableExists,
  type CreateTableCommandInput,
} from '@aws-sdk/client-dynamodb';
import {
  CreateQueueCommand,
  DeleteQueueCommand,
  GetQueueAttributesCommand,
  PurgeQueueCommand,
  ReceiveMessageCommand,
  SendMessageCommand,
  type Message,
  type SQSClient,
} from '@aws-sdk/client-sqs';
import { PutCommand, ScanCommand } from '@aws-sdk/lib-dynamodb';
import { createApp } from '#src/app';
import {
  buildDynamoClientConfig,
  createDynamoClients,
  createSqsClient,
  type DynamoClients,
} from '#src/aws/clients';
import { SimulatedPaymentGateway, type PaymentGateway } from '#src/payments/paymentGateway';
import { OutboxRelay, SqsMessageSender, type OutboxRelayDeps } from '#src/relay/outboxRelay';
import { DynamoSagaRepository, type SagaRepository } from '#src/repositories/saga';
import { PaymentWorker, type MessageOutcome } from '#src/worker/paymentWorker';
import { loadConfig, parseConfig, type AppConfig, type WorkerSettings } from '#src/config';
import { createLogger, type Logger } from '#src/logger';
import { DynamoIdempotencyRepository } from '#src/repositories/idempotency';
import { DynamoInventoryRepository } from '#src/repositories/inventory';
import {
  DynamoOrderCreationWriter,
  type OrderCreationTables,
  type OrderCreationWriter,
} from '#src/repositories/orderCreation';
import { DynamoOrderTransitions, type PaymentClaimRepository } from '#src/repositories/orderTransitions';
import { DynamoOrdersRepository, type OrdersRepository } from '#src/repositories/orders';
import type { Inventory } from '#src/types';
import { seedInventory, type SeedProduct } from '#scripts/seedData';

/** Overrides for the app startApp builds. */
export interface StartAppOptions {
  /** Wrap or replace the transaction writer to inject faults. */
  readonly writer?: OrderCreationWriter;
  readonly logger?: Logger;
  readonly newId?: () => string;
  readonly now?: () => Date;
}

/**
 * Isolated LocalStack resources for one test file: fresh tables with a unique suffix, so tests
 * never touch the tables `npm run seed` / `npm run dev` use, and are dropped after.
 */
export class Harness {
  readonly config: AppConfig;
  readonly clients: DynamoClients;
  readonly tables: OrderCreationTables;
  readonly inventoryTable: string;
  readonly ordersTable: string;
  readonly inventory: DynamoInventoryRepository;
  readonly orders: DynamoOrdersRepository;
  readonly idempotency: DynamoIdempotencyRepository;
  readonly writer: DynamoOrderCreationWriter;
  readonly processedEventsTable: string;
  readonly saga: DynamoSagaRepository;
  readonly transitions: DynamoOrderTransitions;
  readonly sqs: SQSClient;
  readonly queueName: string;
  readonly dlqName: string;
  readonly lifecycleQueueName: string;
  readonly paymentAttemptsTable: string;
  queueUrl = '';
  dlqUrl = '';
  lifecycleQueueUrl = '';
  protected readonly admin: DynamoDBClient;
  private readonly servers: Server[] = [];
  private readonly stats = new Map<string, ServerStats>();
  protected readonly suffix: string;

  /** `env` is parsed like process.env on top of it, e.g. { RESERVATION_TIMEOUT_MS: '2000' }. */
  constructor(label: string, env: Record<string, string> = {}) {
    this.suffix = `${label}-${randomUUID().slice(0, 8)}`;
    this.tables = {
      inventory: `it-Inventory-${this.suffix}`,
      orders: `it-Orders-${this.suffix}`,
      outbox: `it-Outbox-${this.suffix}`,
      idempotency: `it-IdempotencyKeys-${this.suffix}`,
    };
    this.processedEventsTable = `it-ProcessedEvents-${this.suffix}`;
    this.queueName = `it-events-${this.suffix}`;
    this.dlqName = `it-dlq-${this.suffix}`;
    this.lifecycleQueueName = `it-lifecycle-${this.suffix}`;
    this.paymentAttemptsTable = `it-PaymentAttempts-${this.suffix}`;
    this.inventoryTable = this.tables.inventory;
    this.ordersTable = this.tables.orders;
    loadConfig(); // loads .env into process.env, if present
    const base = parseConfig({ ...process.env, ...env });
    this.config = {
      ...base,
      paymentAttemptsTable: this.paymentAttemptsTable,
      orderLifecycleQueue: this.lifecycleQueueName,
      inventoryTable: this.tables.inventory,
      ordersTable: this.tables.orders,
      outboxTable: this.tables.outbox,
      idempotencyTable: this.tables.idempotency,
      processedEventsTable: this.processedEventsTable,
      orderEventsQueue: this.queueName,
      orderEventsDlq: this.dlqName,
      // Fast retries in tests; production defaults live in src/config.ts.
      worker: { ...base.worker, waitTimeSeconds: 1, visibilityTimeoutSeconds: 5, retryDelaySeconds: 0 },
    };
    this.clients = createDynamoClients(this.config);
    this.admin = new DynamoDBClient(buildDynamoClientConfig(this.config));
    this.inventory = new DynamoInventoryRepository(this.clients, this.tables.inventory);
    this.orders = new DynamoOrdersRepository(this.clients, this.tables.orders);
    this.idempotency = new DynamoIdempotencyRepository(this.clients, this.tables.idempotency);
    this.sqs = createSqsClient(this.config);
    this.saga = new DynamoSagaRepository(
      this.clients,
      {
        inventory: this.tables.inventory,
        orders: this.tables.orders,
        processedEvents: this.processedEventsTable,
        outbox: this.tables.outbox,
        outboxPendingShards: this.config.outboxPendingShards,
      },
      this.config.txRetry,
    );
    this.transitions = new DynamoOrderTransitions(
      this.clients,
      { inventory: this.tables.inventory, orders: this.tables.orders, outbox: this.tables.outbox },
      {
        paymentPendingTimeoutMs: this.config.reconciliation.paymentPendingTimeoutMs,
        reconcileShards: this.config.reconciliation.shards,
        outboxPendingShards: this.config.outboxPendingShards,
      },
      this.config.txRetry,
    );
    this.writer = new DynamoOrderCreationWriter(this.clients, this.tables, this.config.txRetry, (id) =>
      this.inventory.getRawItem(id),
    );
  }

  /** Table definitions mirror scripts/localstack-init.sh. */
  protected tableDefinitions(): CreateTableCommandInput[] {
    /** A pay-per-request table with a string partition key. */
    const simple = (TableName: string, key: string): CreateTableCommandInput => ({
      TableName,
      AttributeDefinitions: [{ AttributeName: key, AttributeType: 'S' }],
      KeySchema: [{ AttributeName: key, KeyType: 'HASH' }],
      BillingMode: 'PAY_PER_REQUEST',
    });
    return [
      simple(this.tables.inventory, 'productId'),
      {
        TableName: this.tables.orders,
        AttributeDefinitions: [
          { AttributeName: 'orderId', AttributeType: 'S' },
          { AttributeName: 'reconcileShard', AttributeType: 'S' },
          { AttributeName: 'reconcileAt', AttributeType: 'S' },
        ],
        KeySchema: [{ AttributeName: 'orderId', KeyType: 'HASH' }],
        GlobalSecondaryIndexes: [
          {
            IndexName: 'ReconcileByDeadline',
            KeySchema: [
              { AttributeName: 'reconcileShard', KeyType: 'HASH' },
              { AttributeName: 'reconcileAt', KeyType: 'RANGE' },
            ],
            Projection: { ProjectionType: 'KEYS_ONLY' },
          },
        ],
        BillingMode: 'PAY_PER_REQUEST',
      },
      simple(this.tables.idempotency, 'keyHash'),
      simple(this.processedEventsTable, 'eventId'),
      simple(this.paymentAttemptsTable, 'idempotencyKey'),
      {
        TableName: this.tables.outbox,
        AttributeDefinitions: [
          { AttributeName: 'eventId', AttributeType: 'S' },
          { AttributeName: 'pendingShard', AttributeType: 'S' },
          { AttributeName: 'occurredAt', AttributeType: 'S' },
        ],
        KeySchema: [{ AttributeName: 'eventId', KeyType: 'HASH' }],
        GlobalSecondaryIndexes: [
          {
            IndexName: 'PendingByShard',
            KeySchema: [
              { AttributeName: 'pendingShard', KeyType: 'HASH' },
              { AttributeName: 'occurredAt', KeyType: 'RANGE' },
            ],
            Projection: { ProjectionType: 'ALL' },
          },
        ],
        BillingMode: 'PAY_PER_REQUEST',
      },
    ];
  }

  /** Creates every table and waits until each exists. */
  async createTables(): Promise<void> {
    for (const def of this.tableDefinitions()) {
      await this.admin.send(new CreateTableCommand(def));
      await waitUntilTableExists({ client: this.admin, maxWaitTime: 30 }, { TableName: def.TableName });
    }
  }

  /** Closes the app servers, deletes this harness's tables and queues, and closes the clients. */
  async destroy(): Promise<void> {
    await Promise.all(this.servers.map((s) => new Promise<void>((resolve) => s.close(() => resolve()))));
    for (const def of this.tableDefinitions()) {
      await this.admin.send(new DeleteTableCommand({ TableName: def.TableName })).catch(() => undefined);
    }
    for (const QueueUrl of [this.queueUrl, this.dlqUrl, this.lifecycleQueueUrl]) {
      if (QueueUrl !== '') await this.sqs.send(new DeleteQueueCommand({ QueueUrl })).catch(() => undefined);
    }
    this.admin.destroy();
    this.clients.destroy();
    this.sqs.destroy();
  }

  /**
   * Per-test main queue + DLQ, mirroring scripts/localstack-init.sh but with a short visibility
   * timeout so redelivery and redrive happen within a test.
   */
  async createQueues(options: { visibilityTimeoutSeconds?: number; maxReceiveCount?: number } = {}): Promise<void> {
    const dlq = await this.sqs.send(new CreateQueueCommand({ QueueName: this.dlqName }));
    this.dlqUrl = dlq.QueueUrl ?? '';
    const attrs = await this.sqs.send(
      new GetQueueAttributesCommand({ QueueUrl: this.dlqUrl, AttributeNames: ['QueueArn'] }),
    );
    const main = await this.sqs.send(
      new CreateQueueCommand({
        QueueName: this.queueName,
        Attributes: {
          VisibilityTimeout: String(options.visibilityTimeoutSeconds ?? 5),
          RedrivePolicy: JSON.stringify({
            deadLetterTargetArn: attrs.Attributes?.['QueueArn'],
            maxReceiveCount: String(options.maxReceiveCount ?? 5),
          }),
        },
      }),
    );
    this.queueUrl = main.QueueUrl ?? '';
    const lifecycle = await this.sqs.send(new CreateQueueCommand({ QueueName: this.lifecycleQueueName }));
    this.lifecycleQueueUrl = lifecycle.QueueUrl ?? '';
  }

  /** Empties the main queue, the DLQ and the lifecycle queue. */
  async purgeQueues(): Promise<void> {
    for (const QueueUrl of [this.queueUrl, this.dlqUrl, this.lifecycleQueueUrl]) await this.sqs.send(new PurgeQueueCommand({ QueueUrl }));
  }

  /** A relay wired to this harness's outbox and queues; `overrides` replaces any dependency. */
  makeRelay(overrides: Partial<OutboxRelayDeps> = {}): OutboxRelay {
    return new OutboxRelay({
      doc: this.clients.doc,
      outboxTable: this.tables.outbox,
      shards: this.config.outboxPendingShards,
      sender: new SqsMessageSender(this.sqs, this.queueUrl),
      routes: { ORDER_CANCELLED: new SqsMessageSender(this.sqs, this.lifecycleQueueUrl) },
      log: createLogger(testLogLevel()),
      pageSize: this.config.relay.pageSize,
      ...overrides,
    });
  }

  /** A payment worker wired to this harness's tables and queue; each option replaces one dependency. */
  makeWorker(
    options: {
      gateway?: PaymentGateway;
      saga?: SagaRepository;
      claims?: PaymentClaimRepository;
      orders?: OrdersRepository;
      now?: () => Date;
      logger?: Logger;
      settings?: Partial<WorkerSettings>;
    } = {},
  ): PaymentWorker {
    return new PaymentWorker({
      sqs: this.sqs,
      queueUrl: this.queueUrl,
      orders: options.orders ?? this.orders,
      saga: options.saga ?? this.saga,
      claims: options.claims ?? this.transitions,
      ...(options.now !== undefined ? { now: options.now } : {}),
      gateway: options.gateway ?? new SimulatedPaymentGateway(this.config.paymentDeclineAboveCents),
      settings: { ...this.config.worker, ...options.settings },
      log: options.logger ?? createLogger(testLogLevel()),
    });
  }

  /** Runs the relay until a pass publishes nothing. */
  async drainRelay(relay: OutboxRelay = this.makeRelay()): Promise<number> {
    let total = 0;
    for (;;) {
      const r = await relay.runOnce();
      total += r.published;
      if (r.published === 0 && r.failed === 0) return total;
    }
  }

  /**
   * Polls until `emptyPolls` consecutive receives return nothing (each waits up to 1 s), or the
   * deadline passes. Returns every outcome observed.
   */
  async drainWorker(worker: PaymentWorker, options: { emptyPolls?: number; timeoutMs?: number } = {}) {
    const outcomes: MessageOutcome[] = [];
    const deadline = Date.now() + (options.timeoutMs ?? 30_000);
    let empty = 0;
    while (empty < (options.emptyPolls ?? 2) && Date.now() < deadline) {
      const batch = await worker.pollOnce(1);
      outcomes.push(...batch);
      empty = batch.length === 0 ? empty + 1 : 0;
    }
    return outcomes;
  }

  /** Sends an arbitrary message body to the main queue, e.g. a poison message. */
  async sendRaw(body: string): Promise<void> {
    await this.sqs.send(new SendMessageCommand({ QueueUrl: this.queueUrl, MessageBody: body }));
  }

  /** Receives (without deleting) whatever is visible on a queue, for assertions. */
  async peekAll(queueUrl: string, polls = 3): Promise<Message[]> {
    const seen = new Map<string, Message>();
    for (let i = 0; i < polls; i++) {
      const out = await this.sqs.send(
        new ReceiveMessageCommand({
          QueueUrl: queueUrl,
          MaxNumberOfMessages: 10,
          WaitTimeSeconds: 1,
          VisibilityTimeout: 30,
          MessageSystemAttributeNames: ['ApproximateReceiveCount'],
        }),
      );
      for (const m of out.Messages ?? []) seen.set(m.MessageId ?? '', m);
    }
    return [...seen.values()];
  }

  /** Approximate visible and in-flight message counts for a queue. */
  async queueDepth(queueUrl: string): Promise<{ visible: number; inFlight: number }> {
    const out = await this.sqs.send(
      new GetQueueAttributesCommand({
        QueueUrl: queueUrl,
        AttributeNames: ['ApproximateNumberOfMessages', 'ApproximateNumberOfMessagesNotVisible'],
      }),
    );
    return {
      visible: Number(out.Attributes?.['ApproximateNumberOfMessages'] ?? 0),
      inFlight: Number(out.Attributes?.['ApproximateNumberOfMessagesNotVisible'] ?? 0),
    };
  }

  /** Full consistent scan of one of this harness's tables (test assertions only). */
  async scanAll(tableName: string): Promise<Array<Record<string, unknown>>> {
    const items: Array<Record<string, unknown>> = [];
    let ExclusiveStartKey: Record<string, unknown> | undefined;
    do {
      const out = await this.clients.doc.send(
        new ScanCommand({ TableName: tableName, ConsistentRead: true, ExclusiveStartKey }),
      );
      items.push(...(out.Items ?? []));
      ExclusiveStartKey = out.LastEvaluatedKey;
    } while (ExclusiveStartKey !== undefined);
    return items;
  }

  /** Seeds products into this harness's Inventory table. */
  seed(products: readonly SeedProduct[]): Promise<Inventory[]> {
    return seedInventory(this.clients.doc, this.inventoryTable, products);
  }

  /** Writes a raw item, bypassing validation (to simulate legacy/malformed data). */
  async putRawInventory(item: Record<string, unknown>): Promise<void> {
    await this.clients.doc.send(new PutCommand({ TableName: this.inventoryTable, Item: item }));
  }

  /** Strongly consistent read of an inventory item. */
  async readInventory(productId: string): Promise<Inventory | undefined> {
    return this.inventory.getItem(productId);
  }

  /** Starts the real Express app on an ephemeral port, wired to this harness's tables. */
  async startApp(options: StartAppOptions = {}): Promise<string> {
    const app = createApp({
      inventory: this.inventory,
      orders: this.orders,
      idempotency: this.idempotency,
      writer: options.writer ?? this.writer,
      outboxPendingShards: this.config.outboxPendingShards,
      idempotencyTtlSeconds: this.config.idempotencyTtlSeconds,
      reservationTimeoutMs: this.config.reconciliation.reservationTimeoutMs,
      reconcileShards: this.config.reconciliation.shards,
      // Set TEST_LOG_LEVEL=info (or debug) to see the app's structured logs during a run.
      logger: options.logger ?? createLogger(testLogLevel()),
      ...(options.newId !== undefined ? { newId: options.newId } : {}),
      ...(options.now !== undefined ? { now: options.now } : {}),
    });
    const server = app.listen(0, '127.0.0.1');
    this.servers.push(server);
    await new Promise<void>((resolve, reject) => {
      server.once('listening', () => resolve());
      server.once('error', reject);
    });
    const base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    const stats: ServerStats = { accepted: 0, inFlight: 0, maxInFlight: 0 };
    server.on('connection', () => {
      stats.accepted++;
    });
    server.on('request', (_req, res) => {
      stats.inFlight++;
      stats.maxInFlight = Math.max(stats.maxInFlight, stats.inFlight);
      res.once('close', () => {
        stats.inFlight--;
      });
    });
    this.stats.set(base, stats);
    return base;
  }

  /** Accepted connections and peak simultaneous in-flight requests for a server from startApp. */
  serverStats(base: string): Readonly<ServerStats> {
    const stats = this.stats.get(base);
    if (stats === undefined) throw new Error(`No server started at ${base}`);
    return stats;
  }
}

/** Connection and request counters for one server started by startApp. */
export interface ServerStats {
  accepted: number;
  inFlight: number;
  maxInFlight: number;
}

/** One parsed response from burstPostOrders. */
export interface BurstResult {
  readonly status: number;
  readonly body: Record<string, unknown>;
}

/**
 * Sends one POST /orders per body, all at the same instant, each on its own pre-established TCP
 * connection.
 *
 * Why not 500 x fetch(): a burst of 500 simultaneous TCP connects overflows the listening socket's
 * accept queue (macOS caps it at kern.ipc.somaxconn = 128). The kernel resets the overflow before
 * Node ever sees it, which is a property of the test client's connection storm, not of the API.
 * Measured on a bare node:http server, the successful count equals min(backlog, 128) exactly.
 *
 * So connections are opened in batches, waiting after each batch until the server has accepted
 * all of them (client and server share this process's event loop, so accept() can lag connect()).
 * Only once every socket is established are all requests written in one synchronous loop.
 * Requests use raw HTTP/1.1 with `Connection: close`, so no client-side pool can cap concurrency.
 */
export async function burstPostOrders(
  h: Harness,
  base: string,
  bodies: readonly unknown[],
  connectBatchSize = 50,
  headers: Record<string, string> = {},
): Promise<PromiseSettledResult<BurstResult>[]> {
  const { hostname, port } = new URL(base);
  const stats = h.serverStats(base);
  const acceptedBefore = stats.accepted;
  const sockets: Socket[] = [];
  try {
    for (let i = 0; i < bodies.length; i += connectBatchSize) {
      const n = Math.min(connectBatchSize, bodies.length - i);
      const batch = await Promise.all(
        Array.from(
          { length: n },
          () =>
            new Promise<Socket>((resolve, reject) => {
              const s = connect(Number(port), hostname);
              s.once('connect', () => resolve(s));
              s.once('error', reject);
            }),
        ),
      );
      sockets.push(...batch);
      const deadline = Date.now() + 10_000;
      while (stats.accepted - acceptedBefore < sockets.length) {
        if (Date.now() > deadline) throw new Error('server did not accept pre-opened connections');
        await new Promise((r) => setImmediate(r));
      }
    }
  } catch (err) {
    for (const s of sockets) s.destroy();
    throw err;
  }

  const pending = sockets.map((socket, i) =>
    rawPost(socket, hostname, '/orders', JSON.stringify(bodies[i]), headers),
  );
  return Promise.allSettled(pending);
}

/** Writes one HTTP/1.1 POST on an open socket and parses the response once the server closes it. */
function rawPost(
  socket: Socket,
  host: string,
  path: string,
  json: string,
  headers: Record<string, string>,
): Promise<BurstResult> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    socket.on('data', (c: Buffer) => chunks.push(c));
    socket.once('error', reject);
    socket.once('end', () => {
      const raw = Buffer.concat(chunks).toString('utf8');
      const headerEnd = raw.indexOf('\r\n\r\n');
      const statusLine = raw.slice(0, raw.indexOf('\r\n'));
      const status = Number(statusLine.split(' ')[1]);
      if (headerEnd < 0 || !Number.isInteger(status)) {
        reject(new Error(`unparseable HTTP response: ${raw.slice(0, 200)}`));
        return;
      }
      if (/\r\ntransfer-encoding:\s*chunked/i.test(raw.slice(0, headerEnd))) {
        reject(new Error('unexpected chunked response'));
        return;
      }
      try {
        resolve({ status, body: JSON.parse(raw.slice(headerEnd + 4)) as Record<string, unknown> });
      } catch (err) {
        reject(err instanceof Error ? err : new Error(String(err)));
      }
    });
    const extra = Object.entries(headers)
      .map(([k, v]) => `${k}: ${v}\r\n`)
      .join('');
    socket.write(
      `POST ${path} HTTP/1.1\r\nHost: ${host}\r\nContent-Type: application/json\r\n${extra}` +
        `Content-Length: ${Buffer.byteLength(json)}\r\nConnection: close\r\n\r\n${json}`,
    );
  });
}

/** A logger whose JSON lines are kept in memory, so a test can report what the app logged. */
export function captureLogger(): { logger: Logger; lines: Array<Record<string, unknown>> } {
  const lines: Array<Record<string, unknown>> = [];
  const logger = createLogger('info', {
    /** pino writes one JSON line per call. */
    write(chunk: string) {
      lines.push(JSON.parse(chunk) as Record<string, unknown>);
    },
  });
  return { logger, lines };
}

/** Log levels TEST_LOG_LEVEL may name. */
const LEVELS = ['fatal', 'error', 'warn', 'info', 'debug', 'trace', 'silent'] as const;
/** The app's log level in tests: TEST_LOG_LEVEL if it names a valid level, else silent. */
function testLogLevel(): (typeof LEVELS)[number] {
  const wanted = process.env['TEST_LOG_LEVEL'];
  return LEVELS.find((l) => l === wanted) ?? 'silent';
}

/** POSTs a JSON order and returns the status with the parsed body. */
export async function postOrder(
  base: string,
  body: unknown,
  headers: Record<string, string> = {},
): Promise<{ status: number; body: Record<string, unknown> }> {
  const res = await fetch(`${base}/orders`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...headers },
    body: JSON.stringify(body),
  });
  return { status: res.status, body: (await res.json()) as Record<string, unknown> };
}
