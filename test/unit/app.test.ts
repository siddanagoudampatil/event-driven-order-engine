/**
 * Unit tests for the HTTP layer: status codes, sanitized errors, idempotent replays and bounded
 * validation output.
 */

import type { AddressInfo } from 'node:net';
import type { Server } from 'node:http';
import { afterEach, describe, expect, it } from 'vitest';
import { createApp } from '#src/app';
import { InsufficientStockError, InventoryContentionError, ProductNotFoundError } from '#src/errors';
import { createLogger } from '#src/logger';
import { canonicalRequestHash, hashIdempotencyKey, type IdempotencyRepository } from '#src/repositories/idempotency';
import type { InventoryRepository } from '#src/repositories/inventory';
import type { OrderCreationWriter } from '#src/repositories/orderCreation';
import type { OrdersRepository } from '#src/repositories/orders';
import { MAX_DISTINCT_PRODUCTS_PER_ORDER, type IdempotencyRecord, type Order } from '#src/types';
import { MAX_RESPONSE_ISSUES } from '#src/validation';

let server: Server | undefined;
afterEach(async () => {
  await new Promise<void>((resolve) => (server ? server.close(() => resolve()) : resolve()));
  server = undefined;
});

interface Fakes {
  inventory?: Partial<InventoryRepository>;
  orders?: Partial<OrdersRepository>;
  writer?: OrderCreationWriter;
  idempotency?: IdempotencyRepository;
}

/** Starts the app on an ephemeral port with in-memory fakes; `fakes` overrides individual dependencies. */
async function start(fakes: Fakes = {}) {
  const inventory: InventoryRepository = {
    getPrices: async (ids) => new Map(ids.map((id) => [id, 100])),
    getRawItem: async () => undefined,
    ...fakes.inventory,
  };
  const orders: OrdersRepository = { get: async () => undefined, ...fakes.orders };
  const app = createApp({
    inventory,
    orders,
    idempotency: fakes.idempotency ?? { get: async () => undefined },
    writer: fakes.writer ?? { create: async () => undefined },
    outboxPendingShards: 4,
    idempotencyTtlSeconds: 86_400,
    logger: createLogger('silent'),
  });
  server = app.listen(0);
  await new Promise<void>((resolve) => server?.once('listening', () => resolve()));
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

/** POSTs a raw body to /orders with a JSON content type. */
const post = (base: string, body: string, headers: Record<string, string> = {}) =>
  fetch(`${base}/orders`, { method: 'POST', headers: { 'content-type': 'application/json', ...headers }, body });
const validBody = JSON.stringify({ customerId: 'c', items: [{ productId: 'FLASH-001', quantity: 1 }] });

describe('HTTP mapping', () => {
  it('201 with server-computed fields and a request id header', async () => {
    const base = await start();
    const res = await post(base, validBody);
    expect(res.status).toBe(201);
    expect(res.headers.get('x-request-id')).toBeTruthy();
    const body = (await res.json()) as Record<string, unknown>;
    expect(body).toMatchObject({ status: 'INVENTORY_RESERVED', totalAmountCents: 100 });
    expect(res.headers.get('location')).toBe(`/orders/${String(body['orderId'])}`);
  });

  it('400 MALFORMED_JSON for invalid JSON', async () => {
    const base = await start();
    const res = await post(base, '{"customerId": ');
    expect(res.status).toBe(400);
    expect(await res.json()).toEqual({ error: 'MALFORMED_JSON' });
  });

  it('400 with Zod issues for client-sent price/status', async () => {
    const base = await start();
    const res = await post(
      base,
      JSON.stringify({ customerId: 'c', status: 'PAID', items: [{ productId: 'X', quantity: 1, unitPriceCents: 1 }] }),
    );
    expect(res.status).toBe(400);
    const body = (await res.json()) as { error: string; issues: unknown[] };
    expect(body.error).toBe('VALIDATION_ERROR');
    expect(body.issues.length).toBeGreaterThan(0);
  });

  it('409 names the product for confirmed insufficient stock', async () => {
    const base = await start({
      writer: {
        create: async () => {
          throw new InsufficientStockError('FLASH-001', 1, 'condition-image', 0);
        },
      },
    });
    const res = await post(base, validBody);
    expect(res.status).toBe(409);
    expect(await res.json()).toEqual({ error: 'INSUFFICIENT_STOCK', productId: 'FLASH-001' });
  });

  it('404 for an unknown product', async () => {
    const base = await start({
      inventory: {
        getPrices: async () => {
          throw new ProductNotFoundError(['NOPE']);
        },
      },
    });
    const res = await post(base, validBody);
    expect(res.status).toBe(404);
    expect(await res.json()).toEqual({ error: 'PRODUCT_NOT_FOUND', productIds: ['NOPE'] });
  });

  it('500 is sanitized: no stack trace or raw AWS error', async () => {
    const base = await start({
      inventory: {
        getPrices: async () => {
          throw Object.assign(new Error('arn:aws:dynamodb secret detail'), { name: 'InternalServerError' });
        },
      },
    });
    const res = await post(base, validBody);
    expect(res.status).toBe(500);
    const text = await res.text();
    expect(JSON.parse(text)).toEqual({ error: 'INTERNAL_ERROR', requestId: res.headers.get('x-request-id') });
    expect(text).not.toMatch(/arn:aws|InternalServerError|at .*\.ts/);
  });

  it('503 with Retry-After when the transaction retry budget is exhausted', async () => {
    const base = await start({
      writer: {
        create: async () => {
          throw new InventoryContentionError(['FLASH-001'], 'retry budget exhausted (TransactionConflict)');
        },
      },
    });
    const res = await post(base, validBody);
    expect(res.status).toBe(503);
    expect(res.headers.get('retry-after')).toBe('1');
    expect(await res.json()).toEqual({ error: 'SERVICE_UNAVAILABLE', requestId: res.headers.get('x-request-id') });
  });

  it('503 with Retry-After when the price lookup cannot get a DynamoDB connection; no transaction is attempted', async () => {
    // The exact error @smithy/node-http-handler raises when no connected socket is obtained in time.
    const connectionTimeout = Object.assign(
      new Error(
        '@smithy/node-http-handler - the request socket did not establish a connection with the server within the configured timeout of 10000 ms.',
      ),
      { name: 'TimeoutError' },
    );
    let transactionCalls = 0;
    const base = await start({
      inventory: {
        getPrices: async () => {
          throw connectionTimeout;
        },
      },
      writer: { create: async () => void transactionCalls++ },
    });
    const res = await post(base, validBody);
    expect(res.status).toBe(503);
    expect(res.headers.get('retry-after')).toBe('1');
    const text = await res.text();
    expect(JSON.parse(text)).toEqual({ error: 'SERVICE_UNAVAILABLE', requestId: res.headers.get('x-request-id') });
    expect(text).not.toMatch(/smithy|TimeoutError|establish a connection|at .*\.ts/);
    expect(transactionCalls).toBe(0);
  });

  it.each(['short', 'has space in it', 'x'.repeat(129), 'bad/slash-key'])(
    '400 INVALID_IDEMPOTENCY_KEY for %j',
    async (key) => {
      let wrote = false;
      const base = await start({ writer: { create: async () => void (wrote = true) } });
      const res = await post(base, validBody, { 'Idempotency-Key': key });
      expect(res.status).toBe(400);
      expect(((await res.json()) as { error: string }).error).toBe('INVALID_IDEMPOTENCY_KEY');
      expect(wrote).toBe(false);
    },
  );

  describe('with an active idempotency record', () => {
    const KEY = 'client-key-0001';
    const original: Order = {
      orderId: '11111111-1111-4111-8111-111111111111',
      customerId: 'c',
      items: [{ productId: 'FLASH-001', quantity: 1, unitPriceCents: 100 }],
      totalAmountCents: 100,
      status: 'PAID',
      createdAt: '2026-01-01T00:00:00.000Z',
      updatedAt: '2026-01-01T00:01:00.000Z',
    };
    /** An idempotency record for the original order, active until 2999, with the given request hash. */
    const record = (requestHash: string): IdempotencyRecord => ({
      keyHash: hashIdempotencyKey(KEY),
      requestHash,
      orderId: original.orderId,
      createdAt: original.createdAt,
      expiresAt: '2999-01-01T00:00:00.000Z',
      expiresAtEpochSeconds: Math.floor(Date.parse('2999-01-01T00:00:00.000Z') / 1000),
    });

    it('200 replays the original order (current status) without writing', async () => {
      let wrote = false;
      const hash = canonicalRequestHash({ customerId: 'c', items: [{ productId: 'FLASH-001', quantity: 1 }] });
      const base = await start({
        idempotency: { get: async (k) => (k === hashIdempotencyKey(KEY) ? record(hash) : undefined) },
        orders: { get: async (id) => (id === original.orderId ? original : undefined) },
        writer: { create: async () => void (wrote = true) },
      });
      const res = await post(base, validBody, { 'Idempotency-Key': KEY });
      expect(res.status).toBe(200);
      expect(res.headers.get('idempotent-replayed')).toBe('true');
      expect(await res.json()).toEqual(original);
      expect(wrote).toBe(false);
    });

    it('422 IDEMPOTENCY_KEY_REUSED for a different body', async () => {
      const base = await start({ idempotency: { get: async () => record('0'.repeat(64)) } });
      const res = await post(base, validBody, { 'Idempotency-Key': KEY });
      expect(res.status).toBe(422);
      expect(await res.json()).toEqual({ error: 'IDEMPOTENCY_KEY_REUSED' });
    });
  });

  describe('bounded validation output', () => {
    it('caps the issues in a 400 body and reports how many were omitted', async () => {
      const base = await start();
      // 97 empty lines: the line count is valid, so every line is validated (2 issues each).
      const res = await post(base, JSON.stringify({ customerId: 'c', items: Array.from({ length: 97 }, () => ({})) }));
      expect(res.status).toBe(400);
      const body = (await res.json()) as { error: string; issues: unknown[]; issuesOmitted: number };
      expect(body.error).toBe('VALIDATION_ERROR');
      expect(body.issues).toHaveLength(MAX_RESPONSE_ISSUES);
      expect(body.issuesOmitted).toBe(97 * 2 - MAX_RESPONSE_ISSUES);
    });

    it('an oversized items array (near the 100 KB body limit) returns one small issue', async () => {
      const base = await start();
      const payload = JSON.stringify({ customerId: 'c', items: Array.from({ length: 33_000 }, () => ({})) });
      expect(payload.length).toBeGreaterThan(95_000);
      const res = await post(base, payload);
      expect(res.status).toBe(400);
      const text = await res.text();
      expect(text.length).toBeLessThan(1_000);
      const body = JSON.parse(text) as { issues: Array<{ path: unknown[]; code: string }>; issuesOmitted?: number };
      expect(body.issues).toEqual([expect.objectContaining({ code: 'too_big', path: ['items'] })]);
      expect(body.issuesOmitted).toBeUndefined();
    });

    it('caps the keys listed in an unrecognized_keys issue', async () => {
      const base = await start();
      const extra = Object.fromEntries(Array.from({ length: 500 }, (_, i) => [`k${i}`, 1]));
      const res = await post(base, JSON.stringify({ ...JSON.parse(validBody), ...extra }));
      expect(res.status).toBe(400);
      const text = await res.text();
      expect(text.length).toBeLessThan(2_000);
      const issue = (JSON.parse(text) as { issues: Array<Record<string, unknown>> }).issues[0];
      expect(issue).toMatchObject({ code: 'unrecognized_keys', keysOmitted: 480 });
      expect(issue?.['keys']).toHaveLength(20);
    });

    it(`accepts an order with ${MAX_DISTINCT_PRODUCTS_PER_ORDER} distinct products (the supported limit)`, async () => {
      const base = await start();
      const items = Array.from({ length: MAX_DISTINCT_PRODUCTS_PER_ORDER }, (_, i) => ({ productId: `P-${i}`, quantity: 1 }));
      const res = await post(base, JSON.stringify({ customerId: 'c', items }), { 'Idempotency-Key': 'limit-test-0001' });
      expect(res.status).toBe(201);
      expect(((await res.json()) as { items: unknown[] }).items).toHaveLength(MAX_DISTINCT_PRODUCTS_PER_ORDER);
    });
  });

  it('GET /orders/:id returns 404 for unknown or non-UUID ids', async () => {
    const base = await start();
    expect((await fetch(`${base}/orders/not-a-uuid`)).status).toBe(404);
    expect((await fetch(`${base}/orders/11111111-1111-4111-8111-111111111111`)).status).toBe(404);
  });
});
