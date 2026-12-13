import type { AddressInfo } from 'node:net';
import type { Server } from 'node:http';
import { afterEach, describe, expect, it } from 'vitest';
import { createApp } from '../../src/app';
import { InsufficientStockError, ProductNotFoundError } from '../../src/errors';
import { NoopOrderEventsPublisher } from '../../src/events/publisher';
import { createLogger } from '../../src/logger';
import type { InventoryRepository } from '../../src/repositories/inventory';
import type { OrdersRepository } from '../../src/repositories/orders';

let server: Server | undefined;
afterEach(async () => {
  await new Promise<void>((resolve) => (server ? server.close(() => resolve()) : resolve()));
  server = undefined;
});

async function start(overrides: Partial<InventoryRepository> = {}, orders: Partial<OrdersRepository> = {}) {
  const inventory: InventoryRepository = {
    getPrices: async (ids) => new Map(ids.map((id) => [id, 100])),
    reserve: async () => undefined,
    release: async () => undefined,
    ...overrides,
  };
  const ordersRepo: OrdersRepository = { create: async () => undefined, get: async () => undefined, ...orders };
  const app = createApp({
    inventory,
    orders: ordersRepo,
    publisher: new NoopOrderEventsPublisher(),
    logger: createLogger('silent'),
  });
  server = app.listen(0);
  await new Promise<void>((resolve) => server?.once('listening', () => resolve()));
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

const post = (base: string, body: string) =>
  fetch(`${base}/orders`, { method: 'POST', headers: { 'content-type': 'application/json' }, body });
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
      reserve: async () => {
        throw new InsufficientStockError('FLASH-001', 1, 'condition-image', 0);
      },
    });
    const res = await post(base, validBody);
    expect(res.status).toBe(409);
    expect(await res.json()).toEqual({ error: 'INSUFFICIENT_STOCK', productId: 'FLASH-001' });
  });

  it('404 for an unknown product', async () => {
    const base = await start({
      getPrices: async () => {
        throw new ProductNotFoundError(['NOPE']);
      },
    });
    const res = await post(base, validBody);
    expect(res.status).toBe(404);
    expect(await res.json()).toEqual({ error: 'PRODUCT_NOT_FOUND', productIds: ['NOPE'] });
  });

  it('500 is sanitized: no stack trace or raw AWS error', async () => {
    const base = await start({
      getPrices: async () => {
        throw Object.assign(new Error('arn:aws:dynamodb secret detail'), { name: 'InternalServerError' });
      },
    });
    const res = await post(base, validBody);
    expect(res.status).toBe(500);
    const text = await res.text();
    expect(JSON.parse(text)).toEqual({ error: 'INTERNAL_ERROR', requestId: res.headers.get('x-request-id') });
    expect(text).not.toMatch(/arn:aws|InternalServerError|at .*\.ts/);
  });

  it('GET /orders/:id returns 404 for unknown or non-UUID ids', async () => {
    const base = await start();
    expect((await fetch(`${base}/orders/not-a-uuid`)).status).toBe(404);
    expect((await fetch(`${base}/orders/11111111-1111-4111-8111-111111111111`)).status).toBe(404);
  });
});
