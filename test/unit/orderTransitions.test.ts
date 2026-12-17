/**
 * Unit tests that each transition write uses the condition the lifecycle table defines, and fits
 * the transaction limit.
 */

import { describe, expect, it } from 'vitest';
import { cancellationEventId } from '#src/domain/events';
import { findTransition } from '#src/domain/orderLifecycle';
import {
  buildClaimInput,
  buildExpiryCancellation,
  buildPaymentResolution,
  buildRescheduleInput,
} from '#src/repositories/orderTransitions';
import type { Order } from '#src/types';

const TABLES = { inventory: 'Inventory', orders: 'Orders', outbox: 'Outbox' };
const NOW = '2026-01-01T00:20:00.000Z';
/** An INVENTORY_RESERVED order with `lines` products. */
const order = (lines: number): Order => ({
  orderId: '11111111-1111-4111-8111-111111111111',
  customerId: 'c',
  items: Array.from({ length: lines }, (_, i) => ({ productId: `P${i}`, quantity: i + 1, unitPriceCents: 100 })),
  totalAmountCents: 100,
  status: 'INVENTORY_RESERVED',
  createdAt: '2026-01-01T00:00:00.000Z',
  updatedAt: '2026-01-01T00:00:00.000Z',
});

describe('transition writes match the lifecycle table', () => {
  it('claim: reserved and not expired -> PAYMENT_PENDING, next check at claim + payment timeout', () => {
    const input = buildClaimInput('Orders', order(1), NOW, { paymentPendingTimeoutMs: 1_800_000, reconcileShards: 4 });
    expect(input.ConditionExpression).toBe(findTransition('INVENTORY_RESERVED', 'PAYMENT_PENDING')?.condition);
    expect(input.ExpressionAttributeValues).toMatchObject({
      ':pending': 'PAYMENT_PENDING',
      ':reserved': 'INVENTORY_RESERVED',
      ':now': NOW,
      ':checkAt': '2026-01-01T00:50:00.000Z',
      ':shard': expect.stringMatching(/^R#[0-3]$/),
    });
    // Legacy orders without a shard join the index; existing shards are kept.
    expect(input.UpdateExpression).toContain('reconcileShard = if_not_exists(reconcileShard, :shard)');
  });

  it('expiry: reserved and past the deadline -> CANCELLED + releases + ORDER_CANCELLED, leaving the index', () => {
    const tx = buildExpiryCancellation(TABLES, order(3), NOW, 4, 'tok');
    const items = tx.TransactItems ?? [];
    expect(items).toHaveLength(5);
    expect(items[0]?.Update?.ConditionExpression).toBe(findTransition('INVENTORY_RESERVED', 'CANCELLED')?.condition);
    expect(items[0]?.Update?.UpdateExpression).toContain('REMOVE reconcileShard, reconcileAt');
    expect(items[0]?.Update?.ExpressionAttributeValues).toMatchObject({ ':reason': 'RESERVATION_EXPIRED', ':now': NOW });
    expect(items[3]?.Update).toMatchObject({
      Key: { productId: 'P2' },
      ConditionExpression: 'attribute_exists(productId) AND reserved >= :q',
      ExpressionAttributeValues: { ':q': 3 },
    });
    expect(items[4]?.Put).toMatchObject({
      TableName: 'Outbox',
      ConditionExpression: 'attribute_not_exists(eventId)',
      Item: { eventId: cancellationEventId(order(3).orderId), eventType: 'ORDER_CANCELLED' },
    });
  });

  it('a 97-line expiry cancellation fits in 99 actions', () => {
    expect(buildExpiryCancellation(TABLES, order(97), NOW, 4, 't').TransactItems).toHaveLength(99);
  });

  it('payment resolution from PAYMENT_PENDING: PAID is one update; CANCELLED releases and emits', () => {
    const paid = buildPaymentResolution(TABLES, order(2), { outcome: 'PAID', paymentReference: 'sim_1' }, NOW, 4, 't');
    expect(paid.TransactItems).toHaveLength(1);
    expect(paid.TransactItems?.[0]?.Update?.ConditionExpression).toBe(findTransition('PAYMENT_PENDING', 'PAID')?.condition);
    expect(paid.TransactItems?.[0]?.Update?.UpdateExpression).toContain('REMOVE reconcileShard, reconcileAt');

    const voided = buildPaymentResolution(TABLES, order(97), { outcome: 'CANCELLED', cancelReason: 'PAYMENT_VOIDED' }, NOW, 4, 't');
    expect(voided.TransactItems).toHaveLength(99);
    expect(voided.TransactItems?.[0]?.Update?.ConditionExpression).toBe(
      findTransition('PAYMENT_PENDING', 'CANCELLED')?.condition,
    );
  });

  it('reschedule only moves an unchanged PAYMENT_PENDING order', () => {
    expect(buildRescheduleInput('Orders', 'o', 'a', 'b')).toMatchObject({
      UpdateExpression: 'SET reconcileAt = :next',
      ConditionExpression: '#s = :pending AND reconcileAt = :seen',
      ExpressionAttributeValues: { ':next': 'b', ':seen': 'a', ':pending': 'PAYMENT_PENDING' },
    });
  });
});
