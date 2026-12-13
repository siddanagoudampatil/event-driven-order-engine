import { describe, expect, it } from 'vitest';
import { CreateOrderInputSchema, InventorySchema, OrderSchema } from '../../src/types';

const valid = { customerId: 'cust-1', items: [{ productId: 'FLASH-001', quantity: 1 }] };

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
