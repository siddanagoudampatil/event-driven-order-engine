import { randomUUID } from 'node:crypto';
import type { Server } from 'node:http';
import { connect, type AddressInfo, type Socket } from 'node:net';
import {
  CreateTableCommand,
  DeleteTableCommand,
  DynamoDBClient,
  waitUntilTableExists,
} from '@aws-sdk/client-dynamodb';
import { PutCommand } from '@aws-sdk/lib-dynamodb';
import { createApp } from '../../src/app';
import { buildDynamoClientConfig, createDynamoClients, type DynamoClients } from '../../src/aws/clients';
import { loadConfig, type AppConfig } from '../../src/config';
import { NoopOrderEventsPublisher } from '../../src/events/publisher';
import { createLogger, type Logger } from '../../src/logger';
import { DynamoInventoryRepository } from '../../src/repositories/inventory';
import { DynamoOrdersRepository, type OrdersRepository } from '../../src/repositories/orders';
import type { Inventory } from '../../src/types';
import { seedInventory, type SeedProduct } from '../../scripts/seedData';

/**
 * Isolated LocalStack resources for one test file: fresh Inventory/Orders tables with a unique
 * suffix, so tests never touch the tables `npm run seed` / `npm run dev` use, and are dropped after.
 */
export class Harness {
  readonly config: AppConfig;
  readonly clients: DynamoClients;
  readonly inventoryTable: string;
  readonly ordersTable: string;
  readonly inventory: DynamoInventoryRepository;
  readonly orders: DynamoOrdersRepository;
  private readonly admin: DynamoDBClient;
  private readonly servers: Server[] = [];
  private readonly stats = new Map<string, ServerStats>();

  constructor(label: string) {
    const suffix = `${label}-${randomUUID().slice(0, 8)}`;
    this.inventoryTable = `it-Inventory-${suffix}`;
    this.ordersTable = `it-Orders-${suffix}`;
    this.config = { ...loadConfig(), inventoryTable: this.inventoryTable, ordersTable: this.ordersTable };
    this.clients = createDynamoClients(this.config);
    this.admin = new DynamoDBClient(buildDynamoClientConfig(this.config));
    this.inventory = new DynamoInventoryRepository(this.clients, this.inventoryTable);
    this.orders = new DynamoOrdersRepository(this.clients, this.ordersTable);
  }

  async createTables(): Promise<void> {
    for (const [TableName, key] of [
      [this.inventoryTable, 'productId'],
      [this.ordersTable, 'orderId'],
    ] as const) {
      await this.admin.send(
        new CreateTableCommand({
          TableName,
          AttributeDefinitions: [{ AttributeName: key, AttributeType: 'S' }],
          KeySchema: [{ AttributeName: key, KeyType: 'HASH' }],
          BillingMode: 'PAY_PER_REQUEST',
        }),
      );
      await waitUntilTableExists({ client: this.admin, maxWaitTime: 30 }, { TableName });
    }
  }

  async destroy(): Promise<void> {
    await Promise.all(this.servers.map((s) => new Promise<void>((resolve) => s.close(() => resolve()))));
    for (const TableName of [this.inventoryTable, this.ordersTable]) {
      await this.admin.send(new DeleteTableCommand({ TableName })).catch(() => undefined);
    }
    this.admin.destroy();
    this.clients.destroy();
  }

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

  /** Starts the real Express app on an ephemeral port. `orders` can be wrapped to inject faults. */
  async startApp(orders: OrdersRepository = this.orders, logger?: Logger): Promise<string> {
    const app = createApp({
      inventory: this.inventory,
      orders,
      publisher: new NoopOrderEventsPublisher(),
      // Set TEST_LOG_LEVEL=info (or debug) to see the app's structured logs during a run.
      logger: logger ?? createLogger(testLogLevel()),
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

export interface ServerStats {
  accepted: number;
  inFlight: number;
  maxInFlight: number;
}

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

  const pending = sockets.map((socket, i) => rawPost(socket, hostname, '/orders', JSON.stringify(bodies[i])));
  return Promise.allSettled(pending);
}

function rawPost(socket: Socket, host: string, path: string, json: string): Promise<BurstResult> {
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
    socket.write(
      `POST ${path} HTTP/1.1\r\nHost: ${host}\r\nContent-Type: application/json\r\n` +
        `Content-Length: ${Buffer.byteLength(json)}\r\nConnection: close\r\n\r\n${json}`,
    );
  });
}

/** A logger whose JSON lines are kept in memory, so a test can report what the app logged. */
export function captureLogger(): { logger: Logger; lines: Array<Record<string, unknown>> } {
  const lines: Array<Record<string, unknown>> = [];
  const logger = createLogger('info', {
    write(chunk: string) {
      lines.push(JSON.parse(chunk) as Record<string, unknown>);
    },
  });
  return { logger, lines };
}

const LEVELS = ['fatal', 'error', 'warn', 'info', 'debug', 'trace', 'silent'] as const;
function testLogLevel(): (typeof LEVELS)[number] {
  const wanted = process.env['TEST_LOG_LEVEL'];
  return LEVELS.find((l) => l === wanted) ?? 'silent';
}

export async function postOrder(
  base: string,
  body: unknown,
): Promise<{ status: number; body: Record<string, unknown> }> {
  const res = await fetch(`${base}/orders`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });
  return { status: res.status, body: (await res.json()) as Record<string, unknown> };
}
