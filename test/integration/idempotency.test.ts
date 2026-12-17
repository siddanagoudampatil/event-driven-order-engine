/**
 * Integration tests for Idempotency-Key handling against LocalStack: concurrent same-key requests,
 * body mismatches and logical expiry.
 */

import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, inject, it } from 'vitest';
import { hashIdempotencyKey } from '#src/repositories/idempotency';
import { burstPostOrders, Harness, postOrder } from './harness';

/** A product id unique to this run. */
const pid = (name: string) => `${name}-${randomUUID().slice(0, 8)}`;
/** A fresh, valid Idempotency-Key. */
const newKey = () => `test-${randomUUID()}`;

describe.skipIf(!inject('localstackReachable'))('Idempotency-Key against LocalStack', () => {
  const h = new Harness('idem');
  let base: string;

  beforeAll(async () => {
    await h.createTables();
    base = await h.startApp();
  });
  afterAll(() => h.destroy());

  /** The outbox records for one order. */
  const outboxFor = async (orderId: string) =>
    (await h.scanAll(h.tables.outbox)).filter((r) => r['orderId'] === orderId);

  it('50 concurrent same-key, same-body POSTs with ONE unit available -> one order, one reservation, one event', async () => {
    const p = pid('LAST-UNIT');
    await h.seed([{ productId: p, stock: 1, priceCents: 500 }]);
    const key = newKey();
    const body = { customerId: 'idem-1', items: [{ productId: p, quantity: 1 }] };

    const settled = await burstPostOrders(h, base, Array.from({ length: 50 }, () => body), 25, {
      'Idempotency-Key': key,
    });
    const responses = settled.map((r) => {
      if (r.status !== 'fulfilled') throw new Error(`request failed: ${String(r.reason)}`);
      return r.value;
    });
    const byStatus = new Map<number, number>();
    for (const r of responses) byStatus.set(r.status, (byStatus.get(r.status) ?? 0) + 1);
    const orderIds = new Set(responses.map((r) => String(r.body['orderId'])));
    const peak = h.serverStats(base).maxInFlight;
    console.log(
      `\nIdempotency race: 50 same-key POSTs, stock 1 -> ${[...byStatus].map(([s, n]) => `${s} x ${n}`).join(', ')}; ` +
        `distinct orderIds ${orderIds.size}; peak in-flight ${peak}`,
    );

    // Exactly one request created the order; every other one replayed it (never 409: the winner
    // took the last unit, and losers answer from the winner's key before reporting stock).
    expect([...byStatus.keys()].sort()).toEqual([200, 201]);
    expect(byStatus.get(201)).toBe(1);
    expect(byStatus.get(200)).toBe(49);
    expect(orderIds.size).toBe(1);
    const [orderId] = [...orderIds];
    expect(await h.readInventory(p)).toMatchObject({ stock: 1, reserved: 1, available: 0 });
    expect(await outboxFor(String(orderId))).toHaveLength(1);
    const orders = (await h.scanAll(h.tables.orders)).filter((o) => o['customerId'] === 'idem-1');
    expect(orders).toHaveLength(1);
    const record = await h.idempotency.get(hashIdempotencyKey(key));
    expect(record?.orderId).toBe(orderId);
  });

  it('same key, different body -> 422 IDEMPOTENCY_KEY_REUSED and nothing reserved', async () => {
    const p = pid('REUSE');
    await h.seed([{ productId: p, stock: 10, priceCents: 100 }]);
    const key = newKey();
    const first = await postOrder(base, { customerId: 'idem-2', items: [{ productId: p, quantity: 1 }] }, {
      'Idempotency-Key': key,
    });
    expect(first.status).toBe(201);
    const second = await postOrder(base, { customerId: 'idem-2', items: [{ productId: p, quantity: 2 }] }, {
      'Idempotency-Key': key,
    });
    expect(second.status).toBe(422);
    expect(second.body).toEqual({ error: 'IDEMPOTENCY_KEY_REUSED' });
    expect(await h.readInventory(p)).toMatchObject({ reserved: 1, available: 9 });
  });

  it('same key, equivalent body (reordered, split lines) -> 200 with the original order', async () => {
    const a = pid('EQ-A');
    const b = pid('EQ-B');
    await h.seed([
      { productId: a, stock: 10, priceCents: 100 },
      { productId: b, stock: 10, priceCents: 200 },
    ]);
    const key = newKey();
    const first = await postOrder(
      base,
      { customerId: 'idem-3', items: [{ productId: a, quantity: 2 }, { productId: b, quantity: 1 }] },
      { 'Idempotency-Key': key },
    );
    const replay = await postOrder(
      base,
      {
        customerId: 'idem-3',
        items: [
          { productId: b, quantity: 1 },
          { productId: a, quantity: 1 },
          { productId: a, quantity: 1 },
        ],
      },
      { 'Idempotency-Key': key },
    );
    expect(first.status).toBe(201);
    expect(replay.status).toBe(200);
    expect(replay.body).toEqual(first.body);
    expect(await h.readInventory(a)).toMatchObject({ reserved: 2, available: 8 });
    expect(await h.readInventory(b)).toMatchObject({ reserved: 1, available: 9 });
  });

  it('a key can be reused after its logical expiry, before TTL deletes the record', async () => {
    const p = pid('EXPIRY');
    await h.seed([{ productId: p, stock: 10, priceCents: 100 }]);
    const key = newKey();
    const t0 = new Date('2026-06-01T00:00:00.000Z');
    const early = await h.startApp({ now: () => t0 });
    const first = await postOrder(early, { customerId: 'idem-4', items: [{ productId: p, quantity: 1 }] }, {
      'Idempotency-Key': key,
    });
    expect(first.status).toBe(201);

    // Just before the deadline the key is still active: a different body is rejected.
    const beforeExpiry = await h.startApp({ now: () => new Date(t0.getTime() + (h.config.idempotencyTtlSeconds - 1) * 1000) });
    const rejected = await postOrder(beforeExpiry, { customerId: 'idem-4', items: [{ productId: p, quantity: 3 }] }, {
      'Idempotency-Key': key,
    });
    expect(rejected.status).toBe(422);

    // At the deadline the key is logically expired (the record still exists: TTL has not run).
    const atExpiry = await h.startApp({ now: () => new Date(t0.getTime() + h.config.idempotencyTtlSeconds * 1000) });
    expect(await h.idempotency.get(hashIdempotencyKey(key))).toBeDefined();
    const second = await postOrder(atExpiry, { customerId: 'idem-4', items: [{ productId: p, quantity: 3 }] }, {
      'Idempotency-Key': key,
    });
    expect(second.status).toBe(201);
    expect(second.body['orderId']).not.toBe(first.body['orderId']);
    expect((await h.idempotency.get(hashIdempotencyKey(key)))?.orderId).toBe(second.body['orderId']);
    expect(await h.readInventory(p)).toMatchObject({ reserved: 4, available: 6 });
  });

  it('rejects a malformed Idempotency-Key with 400 before touching inventory', async () => {
    const res = await postOrder(base, { customerId: 'idem-5', items: [{ productId: 'X', quantity: 1 }] }, {
      'Idempotency-Key': 'short',
    });
    expect(res.status).toBe(400);
    expect(res.body['error']).toBe('INVALID_IDEMPOTENCY_KEY');
  });
});
