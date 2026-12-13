import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, inject, it } from 'vitest';
import { AmbiguousWriteError, WriteRejectedError } from '../../src/errors';
import type { OrdersRepository } from '../../src/repositories/orders';
import type { Order } from '../../src/types';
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

  describe('order-write failures (fault injected in the orders repository; inventory is real)', () => {
    const wrap = (create: (order: Order) => Promise<void>): OrdersRepository => ({
      create,
      get: (id, opts) => h.orders.get(id, opts),
    });

    it('definite failure: releases the reservation', async () => {
      const p = pid('DEFINITE');
      await h.seed([{ productId: p, stock: 5, priceCents: 100 }]);
      const faulty = await h.startApp(
        wrap(async (order) => {
          throw new WriteRejectedError('createOrder', order.items.map((i) => i.productId), 'ValidationException');
        }),
      );
      const res = await postOrder(faulty, { customerId: 'c5', items: [{ productId: p, quantity: 2 }] });
      expect(res.status).toBe(500);
      expect(await h.readInventory(p)).toMatchObject({ stock: 5, reserved: 0, available: 5 });
    });

    it('ambiguous failure with no stored order: keeps the reservation for reconciliation', async () => {
      const p = pid('AMBIG');
      await h.seed([{ productId: p, stock: 5, priceCents: 100 }]);
      const faulty = await h.startApp(
        wrap(async (order) => {
          throw new AmbiguousWriteError('createOrder', order.items.map((i) => i.productId));
        }),
      );
      const res = await postOrder(faulty, { customerId: 'c6', items: [{ productId: p, quantity: 2 }] });
      expect(res.status).toBe(500);
      expect(res.body).toEqual({ error: 'INTERNAL_ERROR', requestId: expect.any(String) });
      expect(await h.readInventory(p)).toMatchObject({ stock: 5, reserved: 2, available: 3 });
    });

    it('ambiguous failure where the write actually committed: consistent read confirms it -> 201', async () => {
      const p = pid('COMMITTED');
      await h.seed([{ productId: p, stock: 5, priceCents: 100 }]);
      const faulty = await h.startApp(
        wrap(async (order) => {
          await h.orders.create(order); // the write lands...
          throw new AmbiguousWriteError('createOrder', [p]); // ...but the response is "lost"
        }),
      );
      const res = await postOrder(faulty, { customerId: 'c7', items: [{ productId: p, quantity: 1 }] });
      expect(res.status).toBe(201);
      expect(await h.orders.get(String(res.body['orderId']), { consistent: true })).toEqual(res.body);
      expect(await h.readInventory(p)).toMatchObject({ stock: 5, reserved: 1, available: 4 });
    });
  });
});
