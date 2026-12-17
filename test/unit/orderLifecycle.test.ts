/** Unit tests for the order state machine table and the event and shard helpers built on it. */

import { describe, expect, it } from 'vitest';
import {
  cancellationEventId,
  orderCancelledOutboxRecord,
  reconcileShardFor,
  toEnvelope,
} from '#src/domain/events';
import { isAllowedTransition, ORDER_TRANSITIONS, type TransitionOwner } from '#src/domain/orderLifecycle';
import { toPublicOrder } from '#src/repositories/orders';
import { OrderEventEnvelopeSchema, OrderRecordSchema, OrderStatusSchema, type OrderStatus } from '#src/types';

const STATUSES = OrderStatusSchema.options;

/** The complete list of allowed (from -> to: owners). Everything else is forbidden. */
const ALLOWED: Record<string, readonly TransitionOwner[]> = {
  'null->INVENTORY_RESERVED': ['api'],
  'INVENTORY_RESERVED->PAYMENT_PENDING': ['worker'],
  'INVENTORY_RESERVED->CANCELLED': ['worker', 'reconciler'],
  'PAYMENT_PENDING->PAID': ['worker', 'reconciler'],
  'PAYMENT_PENDING->CANCELLED': ['worker', 'reconciler'],
  'PAID->COMPLETED': [],
};

describe('order lifecycle', () => {
  const pairs: Array<[OrderStatus | null, OrderStatus]> = [null, ...STATUSES].flatMap((from) =>
    STATUSES.map((to): [OrderStatus | null, OrderStatus] => [from, to]),
  );

  it.each(pairs)('%s -> %s is allowed only if listed, and only for its owners', (from, to) => {
    const owners = ALLOWED[`${String(from)}->${to}`];
    expect(isAllowedTransition(from, to)).toBe(owners !== undefined);
    for (const owner of ['api', 'worker', 'reconciler'] as const) {
      expect(isAllowedTransition(from, to, owner)).toBe(owners?.includes(owner) ?? false);
    }
  });

  it('the table has exactly the listed transitions', () => {
    expect(ORDER_TRANSITIONS.map((t) => `${String(t.from)}->${t.to}`).sort()).toEqual(Object.keys(ALLOWED).sort());
  });

  it('forbids the old direct path and every move out of a terminal state', () => {
    expect(isAllowedTransition('INVENTORY_RESERVED', 'PAID')).toBe(false);
    expect(isAllowedTransition('PAID', 'CANCELLED')).toBe(false);
    for (const to of STATUSES) expect(isAllowedTransition('CANCELLED', to)).toBe(false);
    expect(isAllowedTransition('PAYMENT_PENDING', 'INVENTORY_RESERVED')).toBe(false);
  });

  it('the worker cannot claim after the deadline; expiry needs the deadline to have passed', () => {
    const claim = ORDER_TRANSITIONS.find((t) => t.to === 'PAYMENT_PENDING');
    const expire = ORDER_TRANSITIONS.find((t) => t.from === 'INVENTORY_RESERVED' && t.to === 'CANCELLED');
    expect(claim?.condition).toContain('reservationExpiresAt > :now');
    expect(expire?.condition).toBe('#s = :reserved AND reservationExpiresAt <= :now');
  });
});

describe('reconciliation fields and the cancellation event', () => {
  const orderId = '11111111-1111-4111-8111-111111111111';

  it('cancellation event ids are valid UUIDs, stable per order and distinct across orders', () => {
    const id = cancellationEventId(orderId);
    expect(id).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-8[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
    expect(cancellationEventId(orderId)).toBe(id);
    expect(cancellationEventId('22222222-2222-4222-8222-222222222222')).not.toBe(id);
  });

  it('builds a valid ORDER_CANCELLED envelope listing the released lines', () => {
    const order = {
      orderId,
      customerId: 'c',
      items: [
        { productId: 'A', quantity: 2, unitPriceCents: 100 },
        { productId: 'B', quantity: 1, unitPriceCents: 5 },
      ],
    };
    const record = orderCancelledOutboxRecord(order, 'RESERVATION_EXPIRED', '2026-01-01T00:15:00.000Z', 4);
    expect(record.pendingShard).toMatch(/^P#[0-3]$/);
    const envelope = OrderEventEnvelopeSchema.parse(toEnvelope(record));
    expect(envelope).toMatchObject({
      eventType: 'ORDER_CANCELLED',
      payload: { cancelReason: 'RESERVATION_EXPIRED', releasedItems: [{ productId: 'A', quantity: 2 }, { productId: 'B', quantity: 1 }] },
    });
  });

  it('reconcile shards are stable and within range', () => {
    expect(reconcileShardFor(orderId, 4)).toBe(reconcileShardFor(orderId, 4));
    expect(reconcileShardFor(orderId, 4)).toMatch(/^R#[0-3]$/);
  });

  it('the API view of a stored order omits the bookkeeping fields', () => {
    const record = OrderRecordSchema.parse({
      orderId,
      customerId: 'c',
      items: [{ productId: 'A', quantity: 1, unitPriceCents: 100 }],
      totalAmountCents: 100,
      status: 'PAYMENT_PENDING',
      createdAt: '2026-01-01T00:00:00.000Z',
      updatedAt: '2026-01-01T00:00:01.000Z',
      reservationExpiresAt: '2026-01-01T00:15:00.000Z',
      reconcileShard: 'R#2',
      reconcileAt: '2026-01-01T00:30:01.000Z',
      paymentClaimedAt: '2026-01-01T00:00:01.000Z',
    });
    expect(Object.keys(toPublicOrder(record)).sort()).toEqual(
      ['createdAt', 'customerId', 'items', 'orderId', 'status', 'totalAmountCents', 'updatedAt'],
    );
  });
});
