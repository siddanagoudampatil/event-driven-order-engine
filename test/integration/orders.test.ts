/**
 * Integration tests for order creation and reads against LocalStack, including atomic rollback
 * when the transaction fails.
 */

import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, inject, it } from 'vitest';
import { PutCommand } from '@aws-sdk/lib-dynamodb';
import { AmbiguousWriteError } from '#src/errors';
import type { OrderCreationWriter } from '#src/repositories/orderCreation';
import { Harness, postOrder } from './harness';

/** Unique product ids per test so assertions never depend on another test's writes. */
const pid = (name: string) => `${name}-${randomUUID().slice(0, 8)}`;

describe.skipIf(!inject('localstackReachable'))('orders API against LocalStack', () => {
  const h = new Harness('orders');
  let base: string;

  beforeAll(async () => {
    await h.createTables();
    base = await h.startApp();
  });
  afterAll(() => h.destroy());

  it('creates a multi-item order atomically and returns it from GET', async () => {
    const a = pid('A');
    const b = pid('B');
    await h.seed([
      { productId: a, stock: 10, priceCents: 1000 },
      { productId: b, stock: 5, priceCents: 250 },
    ]);
    const res = await postOrder(base, {
      customerId: 'c1',
      items: [
        { productId: a, quantity: 2 },
        { productId: b, quantity: 1 },
        { productId: a, quantity: 1 },
      ],
    });
    expect(res.status).toBe(201);
    expect(res.body).toMatchObject({
      status: 'INVENTORY_RESERVED',
      totalAmountCents: 3 * 1000 + 250,
      items: [
        { productId: a, quantity: 3, unitPriceCents: 1000 },
        { productId: b, quantity: 1, unitPriceCents: 250 },
      ],
    });
    expect(await h.readInventory(a)).toMatchObject({ stock: 10, reserved: 3, available: 7 });
    expect(await h.readInventory(b)).toMatchObject({ stock: 5, reserved: 1, available: 4 });

    const get = await fetch(`${base}/orders/${String(res.body['orderId'])}`);
    expect(get.status).toBe(200);
    expect(await get.json()).toEqual(res.body);
    expect((await fetch(`${base}/orders/${randomUUID()}`)).status).toBe(404);
  });

  it('rejects a multi-item order with one out-of-stock item and leaves the other item unchanged', async () => {
    const ok = pid('OK');
    const short = pid('SHORT');
    await h.seed([
      { productId: ok, stock: 10, priceCents: 100 },
      { productId: short, stock: 1, priceCents: 100 },
    ]);
    const res = await postOrder(base, {
      customerId: 'c2',
      items: [
        { productId: ok, quantity: 4 },
        { productId: short, quantity: 2 },
      ],
    });
    expect(res.status).toBe(409);
    expect(res.body).toEqual({ error: 'INSUFFICIENT_STOCK', productId: short });
    expect(await h.readInventory(ok)).toMatchObject({ stock: 10, reserved: 0, available: 10 });
    expect(await h.readInventory(short)).toMatchObject({ stock: 1, reserved: 0, available: 1 });
  });

  it('returns 404 for an unknown product without reserving anything', async () => {
    const known = pid('KNOWN');
    await h.seed([{ productId: known, stock: 3, priceCents: 100 }]);
    const res = await postOrder(base, {
      customerId: 'c3',
      items: [
        { productId: known, quantity: 1 },
        { productId: pid('MISSING'), quantity: 1 },
      ],
    });
    expect(res.status).toBe(404);
    expect(res.body['error']).toBe('PRODUCT_NOT_FOUND');
    expect(await h.readInventory(known)).toMatchObject({ reserved: 0, available: 3 });
  });

  it('fails explicitly (500, not 409) on a legacy item without `available`', async () => {
    const legacy = pid('LEGACY');
    await h.putRawInventory({ productId: legacy, stock: 5, reserved: 0, priceCents: 100, updatedAt: new Date().toISOString() });
    const res = await postOrder(base, { customerId: 'c4', items: [{ productId: legacy, quantity: 1 }] });
    expect(res.status).toBe(500);
    expect(res.body).toEqual({ error: 'INTERNAL_ERROR', requestId: expect.any(String) });
  });

  it('accepts 97 distinct products with an Idempotency-Key: a 100-action transaction commits', async () => {
    const products = Array.from({ length: 97 }, (_, i) => ({ productId: pid(`LIMIT-${i}`), stock: 2, priceCents: 10 }));
    await h.seed(products);
    const res = await postOrder(
      base,
      { customerId: 'c-limit', items: products.map((p) => ({ productId: p.productId, quantity: 1 })) },
      { 'Idempotency-Key': `limit-${randomUUID()}` },
    );
    expect(res.status).toBe(201);
    expect((res.body['items'] as unknown[]).length).toBe(97);
    for (const p of products) expect(await h.readInventory(p.productId)).toMatchObject({ reserved: 1, available: 1 });
    const outbox = (await h.scanAll(h.tables.outbox)).filter((r) => r['orderId'] === res.body['orderId']);
    expect(outbox).toHaveLength(1);
  });

  describe('atomic creation: failures leave nothing partial (milestone 2 replaces compensation)', () => {
    /** The outbox records for one order. */
    const outboxFor = async (orderId: string) =>
      (await h.scanAll(h.tables.outbox)).filter((r) => r['orderId'] === orderId);

    it('a cancelled transaction (orderId collision on the order Put) rolls back every reservation', async () => {
      // Real DynamoDB cancellation, no mocks: an order already holds the id this request will use.
      const a = pid('ROLLBACK-A');
      const b = pid('ROLLBACK-B');
      await h.seed([
        { productId: a, stock: 5, priceCents: 100 },
        { productId: b, stock: 5, priceCents: 100 },
      ]);
      const takenId = randomUUID();
      await h.clients.doc.send(
        new PutCommand({
          TableName: h.tables.orders,
          Item: {
            orderId: takenId,
            customerId: 'someone-else',
            items: [{ productId: 'X', quantity: 1, unitPriceCents: 1 }],
            totalAmountCents: 1,
            status: 'INVENTORY_RESERVED',
            createdAt: '2026-01-01T00:00:00.000Z',
            updatedAt: '2026-01-01T00:00:00.000Z',
          },
        }),
      );
      let calls = 0;
      const app = await h.startApp({ newId: () => (calls++ === 0 ? takenId : randomUUID()) });
      const res = await postOrder(app, {
        customerId: 'c5',
        items: [
          { productId: a, quantity: 2 },
          { productId: b, quantity: 3 },
        ],
      });
      expect(res.status).toBe(500);
      expect(res.body).toEqual({ error: 'INTERNAL_ERROR', requestId: expect.any(String) });
      // The guarded inventory updates were in the same transaction: none of them committed.
      expect(await h.readInventory(a)).toMatchObject({ stock: 5, reserved: 0, available: 5 });
      expect(await h.readInventory(b)).toMatchObject({ stock: 5, reserved: 0, available: 5 });
      expect((await h.orders.get(takenId, { consistent: true }))?.customerId).toBe('someone-else');
      expect(await outboxFor(takenId)).toHaveLength(0);
    });

    it('ambiguous outcome that never committed: 500, nothing written, nothing to release', async () => {
      const p = pid('AMBIG');
      await h.seed([{ productId: p, stock: 5, priceCents: 100 }]);
      let orderId = '';
      const writer: OrderCreationWriter = {
        create: async (attempt) => {
          orderId = attempt.order.orderId;
          throw new AmbiguousWriteError('createOrder', [p]); // request lost before reaching DynamoDB
        },
      };
      const app = await h.startApp({ writer });
      const res = await postOrder(app, { customerId: 'c6', items: [{ productId: p, quantity: 2 }] });
      expect(res.status).toBe(500);
      expect(res.body).toEqual({ error: 'INTERNAL_ERROR', requestId: expect.any(String) });
      expect(await h.readInventory(p)).toMatchObject({ stock: 5, reserved: 0, available: 5 });
      expect(await h.orders.get(orderId, { consistent: true })).toBeUndefined();
      expect(await outboxFor(orderId)).toHaveLength(0);
    });

    it('ambiguous outcome that did commit: a consistent read confirms it -> 201', async () => {
      const p = pid('COMMITTED');
      await h.seed([{ productId: p, stock: 5, priceCents: 100 }]);
      const writer: OrderCreationWriter = {
        create: async (attempt) => {
          await h.writer.create(attempt); // the transaction lands...
          throw new AmbiguousWriteError('createOrder', [p]); // ...but the response is "lost"
        },
      };
      const app = await h.startApp({ writer });
      const res = await postOrder(app, { customerId: 'c7', items: [{ productId: p, quantity: 1 }] });
      expect(res.status).toBe(201);
      expect(await h.orders.get(String(res.body['orderId']), { consistent: true })).toEqual(res.body);
      expect(await h.readInventory(p)).toMatchObject({ stock: 5, reserved: 1, available: 4 });
      expect(await outboxFor(String(res.body['orderId']))).toHaveLength(1);
    });
  });
});
