/** Unit tests for the saga transaction's shape and the simulated payment provider's decisions. */

import { describe, expect, it } from 'vitest';
import { SimulatedPaymentGateway, TransientPaymentError } from '#src/payments/paymentGateway';
import { buildSagaTransaction } from '#src/repositories/saga';
import type { Order } from '#src/types';

const TABLES = {
  inventory: 'Inventory',
  orders: 'Orders',
  processedEvents: 'ProcessedEvents',
  outbox: 'Outbox',
  outboxPendingShards: 4,
};
/** An order with `lines` products. */
const order = (lines: number): Order => ({
  orderId: '11111111-1111-4111-8111-111111111111',
  customerId: 'c',
  items: Array.from({ length: lines }, (_, i) => ({ productId: `P${i}`, quantity: i + 1, unitPriceCents: 100 })),
  totalAmountCents: 100,
  status: 'INVENTORY_RESERVED',
  createdAt: '2026-01-01T00:00:00.000Z',
  updatedAt: '2026-01-01T00:00:00.000Z',
});
/** A saga step for that order with the given decision. */
const step = (lines: number, decision: Parameters<typeof buildSagaTransaction>[1]['decision']) => ({
  order: order(lines),
  eventId: '22222222-2222-4222-8222-222222222222',
  eventType: 'ORDER_CREATED',
  decision,
  now: '2026-01-01T00:01:00.000Z',
});

describe('buildSagaTransaction', () => {
  it('approved: ProcessedEvents Put + guarded status update to PAID, no inventory writes', () => {
    const tx = buildSagaTransaction(TABLES, step(3, { outcome: 'PAID', paymentReference: 'sim_x' }), 'tok');
    expect(tx.ClientRequestToken).toBe('tok');
    expect(tx.TransactItems).toHaveLength(2);
    expect(tx.TransactItems?.[0]?.Put).toMatchObject({
      TableName: 'ProcessedEvents',
      ConditionExpression: 'attribute_not_exists(eventId)',
      Item: { eventId: '22222222-2222-4222-8222-222222222222', outcome: 'PAID' },
    });
    expect(tx.TransactItems?.[1]?.Update).toMatchObject({
      TableName: 'Orders',
      ConditionExpression: '#s = :pending',
      ExpressionAttributeValues: { ':paid': 'PAID', ':pending': 'PAYMENT_PENDING', ':ref': 'sim_x' },
    });
  });

  it('declined: ProcessedEvents Put + CANCELLED + one guarded release per line + ORDER_CANCELLED', () => {
    const tx = buildSagaTransaction(TABLES, step(3, { outcome: 'CANCELLED', cancelReason: 'PAYMENT_DECLINED' }), 't');
    expect(tx.TransactItems).toHaveLength(6);
    expect(tx.TransactItems?.[1]?.Update?.ExpressionAttributeValues).toMatchObject({
      ':cancelled': 'CANCELLED',
      ':reason': 'PAYMENT_DECLINED',
    });
    expect(tx.TransactItems?.[4]?.Update).toMatchObject({
      TableName: 'Inventory',
      Key: { productId: 'P2' },
      UpdateExpression: 'SET reserved = reserved - :q, available = available + :q, updatedAt = :now',
      ConditionExpression: 'attribute_exists(productId) AND reserved >= :q',
      ExpressionAttributeValues: { ':q': 3 },
    });
  });

  it('a 97-line cancellation fits in exactly 100 actions', () => {
    const tx = buildSagaTransaction(TABLES, step(97, { outcome: 'CANCELLED', cancelReason: 'x' }), 't');
    expect(tx.TransactItems).toHaveLength(100);
  });
});

describe('SimulatedPaymentGateway', () => {
  /** A charge request whose idempotency key is derived from the customer id. */
  const req = (customerId: string, amountCents = 100, deliveryAttempt = 1) => ({
    idempotencyKey: `order-${customerId}`,
    orderId: 'o',
    customerId,
    amountCents,
    deliveryAttempt,
  });

  it('approves with a reference derived from the key, and replays it for the same key', async () => {
    const g = new SimulatedPaymentGateway(1_000);
    const first = await g.charge(req('alice'));
    expect(first).toEqual({ status: 'approved', reference: expect.stringMatching(/^sim_[0-9a-f]{20}$/) });
    expect(await new SimulatedPaymentGateway(1_000).charge(req('alice'))).toEqual(first); // deterministic
    expect(await g.charge(req('alice', 999_999))).toEqual(first); // same key -> original outcome
    expect(g.effects).toBe(1);
  });

  it('declines decline- customers and amounts above the threshold (inclusive limit)', async () => {
    const g = new SimulatedPaymentGateway(1_000);
    expect(await g.charge(req('decline-bob'))).toEqual({ status: 'declined', reason: 'PAYMENT_DECLINED' });
    expect(await g.charge(req('carol', 1_001))).toEqual({ status: 'declined', reason: 'AMOUNT_LIMIT_EXCEEDED' });
    expect((await g.charge(req('dave', 1_000))).status).toBe('approved');
  });

  it('flaky- fails transiently on the first delivery only, without recording an outcome', async () => {
    const g = new SimulatedPaymentGateway(1_000);
    await expect(g.charge(req('flaky-eve', 100, 1))).rejects.toBeInstanceOf(TransientPaymentError);
    expect(g.effects).toBe(0);
    expect((await g.charge(req('flaky-eve', 100, 2))).status).toBe('approved');
  });
});
