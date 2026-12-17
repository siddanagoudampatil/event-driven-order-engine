/** Unit tests for how new orders get their reservation deadline and ReconcileByDeadline keys. */

import { describe, expect, it, vi } from 'vitest';
import { orderCreatedOutboxRecord, reconcileShardFor } from '#src/domain/events';
import { createLogger } from '#src/logger';
import { buildOrderCreationTransaction, type OrderCreationAttempt } from '#src/repositories/orderCreation';
import { OrderService } from '#src/services/orderService';
import type { Order } from '#src/types';

const ORDER_ID = '11111111-1111-4111-8111-111111111111';
const NOW = new Date('2026-01-01T00:00:00.000Z');
const TABLES = { inventory: 'Inventory', orders: 'Orders', outbox: 'Outbox', idempotency: 'IdempotencyKeys' };

/** An OrderService with stub repositories, fixed ids and a fixed clock; `create` places a one-line order. */
function service(options: { reservationTimeoutMs?: number; reconcileShards?: number } = {}) {
  const ids = [ORDER_ID, '33333333-3333-4333-8333-333333333333', '44444444-4444-4444-8444-444444444444'];
  let n = 0;
  const writer = { create: vi.fn<(attempt: OrderCreationAttempt) => Promise<void>>(async () => undefined) };
  const svc = new OrderService({
    inventory: { getPrices: async (pids) => new Map(pids.map((id) => [id, 100])), getRawItem: async () => undefined },
    orders: { get: async () => undefined },
    idempotency: { get: async () => undefined },
    writer,
    outboxPendingShards: 4,
    idempotencyTtlSeconds: 60,
    ...options,
    newId: () => ids[n++ % ids.length] ?? ORDER_ID,
    now: () => NOW,
  });
  /** Places a one-line order through the service. */
  const create = () =>
    svc.createOrder({ customerId: 'c', items: [{ productId: 'A', quantity: 1 }] }, { log: createLogger('silent') });
  return { writer, create };
}

describe('reservation deadline on new orders', () => {
  it('createdAt + RESERVATION_TIMEOUT_MS, on a stable reconcile shard; the API order has no such fields', async () => {
    const f = service({ reservationTimeoutMs: 2_000, reconcileShards: 8 });
    const result = await f.create();
    const attempt = f.writer.create.mock.calls[0]?.[0];
    expect(attempt?.reconciliation).toEqual({
      reservationExpiresAt: '2026-01-01T00:00:02.000Z',
      reconcileShard: reconcileShardFor(ORDER_ID, 8),
    });
    expect(Object.keys(result.order)).not.toContain('reservationExpiresAt');
  });

  it('defaults to 15 minutes and 4 shards', async () => {
    const f = service();
    await f.create();
    expect(f.writer.create.mock.calls[0]?.[0].reconciliation).toEqual({
      reservationExpiresAt: '2026-01-01T00:15:00.000Z',
      reconcileShard: reconcileShardFor(ORDER_ID, 4),
    });
  });

  it('the order Put carries the deadline and enters the index at it', () => {
    const order: Order = {
      orderId: ORDER_ID,
      customerId: 'c',
      items: [{ productId: 'A', quantity: 1, unitPriceCents: 100 }],
      totalAmountCents: 100,
      status: 'INVENTORY_RESERVED',
      createdAt: NOW.toISOString(),
      updatedAt: NOW.toISOString(),
    };
    const { input } = buildOrderCreationTransaction(TABLES, {
      order,
      lines: [{ productId: 'A', quantity: 1 }],
      event: orderCreatedOutboxRecord(order, '22222222-2222-4222-8222-222222222222', 4),
      claimCutoffEpochSeconds: 0,
      clientRequestToken: 't',
      reconciliation: { reservationExpiresAt: '2026-01-01T00:15:00.000Z', reconcileShard: 'R#1' },
    });
    expect(input.TransactItems?.[1]?.Put?.Item).toEqual({
      ...order,
      reservationExpiresAt: '2026-01-01T00:15:00.000Z',
      reconcileShard: 'R#1',
      reconcileAt: '2026-01-01T00:15:00.000Z',
    });
  });
});
