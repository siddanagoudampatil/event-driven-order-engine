/**
 * Unit tests for the Zod schemas: the strict request contract, safe-integer money and counters,
 * and size limits checked before element validation.
 */

import { describe, expect, it } from 'vitest';
import { aggregateLines } from '#src/domain/orderMath';
import {
  CreateOrderInputSchema,
  InventorySchema,
  MAX_DISTINCT_PRODUCTS_PER_ORDER,
  MAX_LINE_ITEMS_PER_REQUEST,
  OrderEventEnvelopeSchema,
  OrderSchema,
} from '#src/types';

const valid = { customerId: 'cust-1', items: [{ productId: 'FLASH-001', quantity: 1 }] };

/** The validation issues for an input that must be rejected; the call asserts that it is. */
function issuesFor(input: unknown) {
  const result = CreateOrderInputSchema.safeParse(input);
  expect(result.success).toBe(false);
  return result.success ? [] : result.error.issues;
}

describe('CreateOrderInputSchema (strict ingress contract)', () => {
  it('accepts a minimal valid order and keeps productId as the client item identifier', () => {
    expect(CreateOrderInputSchema.parse(valid)).toEqual(valid);
  });

  it.each([
    ['price', { price: 1 }],
    ['priceCents', { priceCents: 1 }],
    ['unitPrice', { unitPrice: 1 }],
    ['unitPriceCents', { unitPriceCents: 1 }],
  ])('rejects client-sent item field %s', (_name, extra) => {
    const issues = issuesFor({ ...valid, items: [{ productId: 'FLASH-001', quantity: 1, ...extra }] });
    expect(issues.some((i) => i.code === 'unrecognized_keys')).toBe(true);
  });

  it.each([
    ['status', { status: 'COMPLETED' }],
    ['orderId', { orderId: '00000000-0000-4000-8000-000000000000' }],
    ['totalAmountCents', { totalAmountCents: 1 }],
    ['createdAt', { createdAt: '2026-01-01T00:00:00.000Z' }],
    ['updatedAt', { updatedAt: '2026-01-01T00:00:00.000Z' }],
    ['idempotencyKey (not supported until milestone 2)', { idempotencyKey: 'k' }],
  ])('rejects client-sent order field %s', (_name, extra) => {
    const issues = issuesFor({ ...valid, ...extra });
    expect(issues.some((i) => i.code === 'unrecognized_keys')).toBe(true);
  });

  it('rejects an empty items array', () => {
    expect(issuesFor({ ...valid, items: [] })[0]?.path).toEqual(['items']);
  });

  it.each([
    ['zero', 0],
    ['negative', -1],
    ['fractional', 1.5],
    ['unsafe integer', Number.MAX_SAFE_INTEGER + 1],
    ['string', '1'],
  ])('rejects %s quantity', (_name, quantity) => {
    const issues = issuesFor({ ...valid, items: [{ productId: 'FLASH-001', quantity }] });
    expect(issues[0]?.path).toEqual(['items', 0, 'quantity']);
  });

  it('rejects a missing customerId and an empty productId', () => {
    expect(issuesFor({ items: valid.items })[0]?.path).toEqual(['customerId']);
    expect(issuesFor({ ...valid, items: [{ productId: '', quantity: 1 }] })[0]?.path).toEqual([
      'items',
      0,
      'productId',
    ]);
  });

  // Milestone 2: 97 distinct products + order, outbox and idempotency Puts = 100 actions.
  it('rejects more than 97 line items (the per-order transaction budget)', () => {
    const ok = Array.from({ length: 97 }, (_, i) => ({ productId: `P-${i}`, quantity: 1 }));
    expect(CreateOrderInputSchema.safeParse({ customerId: 'c', items: ok }).success).toBe(true);
    const items = Array.from({ length: 98 }, (_, i) => ({ productId: `P-${i}`, quantity: 1 }));
    expect(issuesFor({ ...valid, items })[0]?.path).toEqual(['items']);
  });
});

describe('money and counters are safe integers', () => {
  const order = {
    orderId: '00000000-0000-4000-8000-000000000000',
    customerId: 'c',
    items: [{ productId: 'P', quantity: 1, unitPriceCents: 1999 }],
    totalAmountCents: 1999,
    status: 'INVENTORY_RESERVED',
    createdAt: '2026-01-01T00:00:00.000Z',
    updatedAt: '2026-01-01T00:00:00.000Z',
  };

  it('accepts integer cents and rejects fractional cents', () => {
    expect(OrderSchema.safeParse(order).success).toBe(true);
    expect(OrderSchema.safeParse({ ...order, totalAmountCents: 19.99 }).success).toBe(false);
  });

  const inv = { productId: 'P', stock: 10, reserved: 3, available: 7, priceCents: 100, updatedAt: order.createdAt };
  it('enforces available + reserved = stock on inventory records', () => {
    expect(InventorySchema.safeParse(inv).success).toBe(true);
    expect(InventorySchema.safeParse({ ...inv, available: 8 }).success).toBe(false);
    expect(InventorySchema.safeParse({ ...inv, available: -1, reserved: 11 }).success).toBe(false);
  });
});

describe('size limits are checked before per-element validation (Zod 4 migration, GHSA-mrhx-c7xc-m3w5)', () => {
  /** A valid request line for product `i`. */
  const line = (i: number) => ({ productId: `P-${i}`, quantity: 1 });

  it(`accepts exactly ${MAX_LINE_ITEMS_PER_REQUEST} raw lines and rejects ${MAX_LINE_ITEMS_PER_REQUEST + 1} with one issue`, () => {
    const atLimit = Array.from({ length: MAX_LINE_ITEMS_PER_REQUEST }, (_, i) => line(i));
    expect(CreateOrderInputSchema.safeParse({ customerId: 'c', items: atLimit }).success).toBe(true);
    const over = issuesFor({ customerId: 'c', items: [...atLimit, line(999)] });
    expect(over).toHaveLength(1);
    expect(over[0]).toMatchObject({ code: 'too_big', path: ['items'], maximum: MAX_LINE_ITEMS_PER_REQUEST });
  });

  it('an oversized array of invalid elements yields one issue, not one per element', () => {
    // ~100 KB of "{}," elements: the HTTP body limit allows this many.
    const items = Array.from({ length: 34_000 }, () => ({}));
    const issues = issuesFor({ customerId: 'c', items });
    expect(issues).toHaveLength(1);
    expect(issues[0]).toMatchObject({ code: 'too_big', path: ['items'] });
  });

  it('raw line count and distinct products are separate limits: 97 lines of one product are 1 distinct product', () => {
    const items = Array.from({ length: MAX_LINE_ITEMS_PER_REQUEST }, () => ({ productId: 'SAME', quantity: 1 }));
    expect(CreateOrderInputSchema.safeParse({ customerId: 'c', items }).success).toBe(true);
    expect(aggregateLines(items)).toEqual([{ productId: 'SAME', quantity: MAX_LINE_ITEMS_PER_REQUEST }]);
    expect(MAX_DISTINCT_PRODUCTS_PER_ORDER).toBe(97);
  });

  it('an unsafe integer gives a single issue with the safe-integer message', () => {
    const issues = issuesFor({ customerId: 'c', items: [{ productId: 'A', quantity: 2 ** 60 }] });
    expect(issues).toHaveLength(1);
    expect(issues[0]).toMatchObject({ code: 'too_big', message: 'Quantity exceeds the maximum safe integer' });
  });

  it('event payload items are bounded to 97 before element validation', () => {
    /** An ORDER_CREATED envelope with the given payload items. */
    const envelope = (items: unknown[]) => ({
      eventId: '22222222-2222-4222-8222-222222222222',
      eventType: 'ORDER_CREATED',
      orderId: '11111111-1111-4111-8111-111111111111',
      occurredAt: '2026-01-01T00:00:00.000Z',
      schemaVersion: 1,
      payload: { orderId: '11111111-1111-4111-8111-111111111111', customerId: 'c', totalAmountCents: 1, items },
    });
    /** A valid stored order line for product `i`. */
    const priced = (i: number) => ({ productId: `P-${i}`, quantity: 1, unitPriceCents: 1 });
    expect(OrderEventEnvelopeSchema.safeParse(envelope(Array.from({ length: 97 }, (_, i) => priced(i)))).success).toBe(true);
    const over = OrderEventEnvelopeSchema.safeParse(envelope(Array.from({ length: 87_000 }, () => ({}))));
    expect(over.success).toBe(false);
    expect(over.error?.issues).toHaveLength(1);
    expect(over.error?.issues[0]?.path).toEqual(['payload', 'items']);
  });

  it('stored orders are not length-bounded: a milestone 1 order with 100 lines stays readable', () => {
    const items = Array.from({ length: 100 }, (_, i) => ({ productId: `P-${i}`, quantity: 1, unitPriceCents: 1 }));
    const order = {
      orderId: '11111111-1111-4111-8111-111111111111',
      customerId: 'c',
      items,
      totalAmountCents: 100,
      status: 'INVENTORY_RESERVED',
      createdAt: '2026-01-01T00:00:00.000Z',
      updatedAt: '2026-01-01T00:00:00.000Z',
    };
    expect(OrderSchema.safeParse(order).success).toBe(true);
  });
});
