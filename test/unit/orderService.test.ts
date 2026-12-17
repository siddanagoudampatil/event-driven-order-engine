/**
 * Unit tests for OrderService.createOrder: the single creation attempt, unknown-outcome recovery
 * and Idempotency-Key handling.
 */

import { describe, expect, it, vi } from 'vitest';
import {
  AmbiguousWriteError,
  IdempotencyKeyConflictError,
  IdempotencyKeyReusedError,
  InsufficientStockError,
  InventoryContentionError,
  OrderAlreadyExistsError,
  OrderNotCreatedError,
  WriteRejectedError,
} from '#src/errors';
import { createLogger } from '#src/logger';
import { canonicalRequestHash, hashIdempotencyKey } from '#src/repositories/idempotency';
import type { OrderCreationAttempt } from '#src/repositories/orderCreation';
import { OrderService } from '#src/services/orderService';
import type { IdempotencyRecord, Order } from '#src/types';

// Milestone 2: order creation is one transaction, so the milestone 1 compensation tests
// ("release the reservation once after a definite order-write failure") no longer apply: a failed
// transaction has nothing to release. They are replaced by tests that the service never releases
// or rebuilds an attempt, and resolves unknown outcomes with consistent reads.

const ORDER_ID = '11111111-1111-4111-8111-111111111111';
const OTHER_ID = '22222222-2222-4222-8222-222222222222';
const NOW = new Date('2026-01-01T00:00:00.000Z');
const NOW_S = Math.floor(NOW.getTime() / 1000);
const TTL = 86_400;
const KEY = 'client-key-0001';
const log = createLogger('silent');

/** An OrderService over vi.fn() fakes, with deterministic ids and a fixed clock. */
function setup() {
  let n = 0;
  const ids = [ORDER_ID, '33333333-3333-4333-8333-333333333333', '44444444-4444-4444-8444-444444444444'];
  const inventory = {
    getPrices: vi.fn(async (pids: readonly string[]) => new Map(pids.map((id) => [id, id === 'A' ? 1999 : 500]))),
    getRawItem: vi.fn(async () => undefined),
  };
  const orders = {
    get: vi.fn<(id: string, o?: { consistent?: boolean }) => Promise<Order | undefined>>(async () => undefined),
  };
  const idempotency = { get: vi.fn<(keyHash: string) => Promise<IdempotencyRecord | undefined>>(async () => undefined) };
  const writer = { create: vi.fn<(attempt: OrderCreationAttempt) => Promise<void>>(async () => undefined) };
  const service = new OrderService({
    inventory,
    orders,
    idempotency,
    writer,
    outboxPendingShards: 4,
    idempotencyTtlSeconds: TTL,
    newId: () => ids[n++ % ids.length] ?? ORDER_ID,
    now: () => NOW,
  });
  return { inventory, orders, idempotency, writer, service };
}
type Fakes = ReturnType<typeof setup>;

const input = {
  customerId: 'cust-1',
  items: [
    { productId: 'A', quantity: 1 },
    { productId: 'B', quantity: 2 },
    { productId: 'A', quantity: 2 },
  ],
};
const expectedLines = [
  { productId: 'A', quantity: 3 },
  { productId: 'B', quantity: 2 },
];
const expectedOrder: Order = {
  orderId: ORDER_ID,
  customerId: 'cust-1',
  items: [
    { productId: 'A', quantity: 3, unitPriceCents: 1999 },
    { productId: 'B', quantity: 2, unitPriceCents: 500 },
  ],
  totalAmountCents: 3 * 1999 + 2 * 500,
  status: 'INVENTORY_RESERVED',
  createdAt: NOW.toISOString(),
  updatedAt: NOW.toISOString(),
};
/**
 * An idempotency record held by another order, active for 10 s past the fixed clock; `over`
 * replaces fields.
 */
const activeRecord = (over: Partial<IdempotencyRecord> = {}): IdempotencyRecord => ({
  keyHash: hashIdempotencyKey(KEY),
  requestHash: canonicalRequestHash(input),
  orderId: OTHER_ID,
  createdAt: NOW.toISOString(),
  expiresAt: new Date((NOW_S + 10) * 1000).toISOString(),
  expiresAtEpochSeconds: NOW_S + 10,
  ...over,
});
/** The creation attempt passed on the `call`-th writer call. */
const attemptOf = (f: Fakes, call = 0) => f.writer.create.mock.calls[call]?.[0] as OrderCreationAttempt;
/** Runs createOrder (keyed when `key` is given) and returns the error it throws. */
const failure = (f: Fakes, key?: string) =>
  f.service.createOrder(input, { log, ...(key !== undefined ? { idempotencyKey: key } : {}) }).catch((e: unknown) => e);

describe('createOrder: one atomic attempt', () => {
  it('aggregates, prices server-side and submits order + event in a single attempt', async () => {
    const f = setup();
    const onOrderId = vi.fn();
    const result = await f.service.createOrder(input, { log, onOrderId });
    expect(result).toEqual({ order: expectedOrder, outcome: 'created' });
    expect(f.writer.create).toHaveBeenCalledTimes(1);
    const attempt = attemptOf(f);
    expect(attempt.lines).toEqual(expectedLines);
    expect(attempt.order).toEqual(expectedOrder);
    expect(attempt.idempotency).toBeUndefined();
    expect(attempt.event).toMatchObject({
      eventType: 'ORDER_CREATED',
      orderId: ORDER_ID,
      occurredAt: NOW.toISOString(),
      schemaVersion: 1,
      payload: { orderId: ORDER_ID, customerId: 'cust-1', totalAmountCents: expectedOrder.totalAmountCents },
      pendingShard: expect.stringMatching(/^P#[0-3]$/),
    });
    expect(attempt.event.eventId).not.toBe(ORDER_ID);
    expect(attempt.clientRequestToken).not.toBe(attempt.event.eventId);
    expect(onOrderId).toHaveBeenCalledWith(ORDER_ID);
    expect(f.idempotency.get).not.toHaveBeenCalled();
  });

  it('keyed: the attempt claims the key with the hash, the orderId, a 24h deadline and a fixed cutoff', async () => {
    const f = setup();
    await f.service.createOrder(input, { log, idempotencyKey: KEY });
    const attempt = attemptOf(f);
    expect(attempt.idempotency).toEqual({
      keyHash: hashIdempotencyKey(KEY),
      requestHash: canonicalRequestHash(input),
      orderId: ORDER_ID,
      createdAt: NOW.toISOString(),
      expiresAt: new Date((NOW_S + TTL) * 1000).toISOString(),
      expiresAtEpochSeconds: NOW_S + TTL,
    });
    expect(attempt.claimCutoffEpochSeconds).toBe(NOW_S);
    expect(JSON.stringify(attempt)).not.toContain(KEY);
  });

  it.each([
    ['insufficient stock', new InsufficientStockError('B', 2, 'condition-image', 0)],
    ['an exhausted retry budget', new InventoryContentionError(['A'], 'exhausted')],
    ['a rejected write', new WriteRejectedError('createOrder', ['A'], 'ValidationException')],
  ])('propagates %s without re-attempting or reading', async (_n, error) => {
    const f = setup();
    f.writer.create.mockRejectedValueOnce(error);
    expect(await failure(f)).toBe(error);
    expect(f.writer.create).toHaveBeenCalledTimes(1);
    expect(f.orders.get).not.toHaveBeenCalled();
  });
});

describe('createOrder: unknown outcomes are resolved by consistent reads, never by release', () => {
  it('returns 201 when a consistent read finds the matching committed order', async () => {
    const f = setup();
    f.writer.create.mockRejectedValueOnce(new AmbiguousWriteError('createOrder', ['A', 'B']));
    const { status, ...rest } = expectedOrder;
    f.orders.get.mockResolvedValueOnce({ status, ...structuredClone(rest) });
    await expect(f.service.createOrder(input, { log })).resolves.toEqual({ order: expectedOrder, outcome: 'created' });
    expect(f.orders.get).toHaveBeenCalledWith(ORDER_ID, { consistent: true });
    expect(f.writer.create).toHaveBeenCalledTimes(1);
  });

  it('accepts a committed order that has already moved on (e.g. PAID): creation fields match', async () => {
    const f = setup();
    f.writer.create.mockRejectedValueOnce(new AmbiguousWriteError('createOrder', ['A']));
    f.orders.get.mockResolvedValueOnce({ ...expectedOrder, status: 'PAID', updatedAt: '2026-01-01T00:00:05.000Z' });
    await expect(f.service.createOrder(input, { log })).resolves.toMatchObject({ outcome: 'created' });
  });

  it('OrderAlreadyExists held by a different order: not committed', async () => {
    const f = setup();
    f.writer.create.mockRejectedValueOnce(new OrderAlreadyExistsError(ORDER_ID));
    f.orders.get.mockResolvedValueOnce({ ...expectedOrder, customerId: 'someone-else' });
    expect(await failure(f)).toMatchObject({ outcome: 'not-committed' });
  });

  it.each<[string, (f: Fakes) => void]>([
    ['no order is found (a missing item does not prove failure)', (f) => f.orders.get.mockResolvedValueOnce(undefined)],
    ['the verification read fails', (f) => f.orders.get.mockRejectedValueOnce(new Error('read timeout'))],
  ])('stays unknown (reconcile) when %s', async (_n, arrange) => {
    const f = setup();
    f.writer.create.mockRejectedValueOnce(new AmbiguousWriteError('createOrder', ['A', 'B']));
    arrange(f);
    const err = await failure(f);
    expect(err).toBeInstanceOf(OrderNotCreatedError);
    expect(err).toMatchObject({ outcome: 'unknown' });
    expect(f.writer.create).toHaveBeenCalledTimes(1);
  });

  it('treats an unclassified writer error as ambiguous, not as "did not commit"', async () => {
    const f = setup();
    f.writer.create.mockRejectedValueOnce(new TypeError('something odd'));
    f.orders.get.mockResolvedValueOnce(structuredClone(expectedOrder));
    await expect(f.service.createOrder(input, { log })).resolves.toMatchObject({ outcome: 'created' });
  });

  it('keyed: an unknown outcome where another request owns the key replays the winner', async () => {
    const f = setup();
    f.writer.create.mockRejectedValueOnce(new AmbiguousWriteError('createOrder', ['A']));
    f.orders.get.mockResolvedValueOnce(undefined); // our order
    f.idempotency.get.mockResolvedValueOnce(undefined).mockResolvedValueOnce(activeRecord());
    f.orders.get.mockResolvedValueOnce({ ...expectedOrder, orderId: OTHER_ID });
    await expect(failure(f, KEY)).resolves.toMatchObject({ outcome: 'replayed', order: { orderId: OTHER_ID } });
  });
});

describe('createOrder: idempotency keys', () => {
  it('replays an active key with the same body without pricing or writing', async () => {
    const f = setup();
    f.idempotency.get.mockResolvedValueOnce(activeRecord());
    f.orders.get.mockResolvedValueOnce({ ...expectedOrder, orderId: OTHER_ID, status: 'PAID' });
    const result = await f.service.createOrder(input, { log, idempotencyKey: KEY });
    expect(result).toMatchObject({ outcome: 'replayed', order: { orderId: OTHER_ID, status: 'PAID' } });
    expect(f.idempotency.get).toHaveBeenCalledWith(hashIdempotencyKey(KEY));
    expect(f.orders.get).toHaveBeenCalledWith(OTHER_ID, { consistent: true });
    expect(f.inventory.getPrices).not.toHaveBeenCalled();
    expect(f.writer.create).not.toHaveBeenCalled();
  });

  it('rejects an active key with a different body (422)', async () => {
    const f = setup();
    f.idempotency.get.mockResolvedValueOnce(activeRecord({ requestHash: 'f'.repeat(64) }));
    expect(await failure(f, KEY)).toBeInstanceOf(IdempotencyKeyReusedError);
    expect(f.writer.create).not.toHaveBeenCalled();
  });

  it('treats a record at its deadline as expired: claims the key anew', async () => {
    const f = setup();
    f.idempotency.get.mockResolvedValueOnce(activeRecord({ expiresAtEpochSeconds: NOW_S, requestHash: 'f'.repeat(64) }));
    await expect(f.service.createOrder(input, { log, idempotencyKey: KEY })).resolves.toMatchObject({
      outcome: 'created',
    });
    expect(attemptOf(f).claimCutoffEpochSeconds).toBe(NOW_S);
  });

  it('lost the key race: same body replays the winner', async () => {
    const f = setup();
    f.writer.create.mockRejectedValueOnce(new IdempotencyKeyConflictError());
    f.idempotency.get.mockResolvedValueOnce(undefined).mockResolvedValueOnce(activeRecord());
    f.orders.get.mockResolvedValueOnce({ ...expectedOrder, orderId: OTHER_ID });
    await expect(failure(f, KEY)).resolves.toMatchObject({ outcome: 'replayed', order: { orderId: OTHER_ID } });
  });

  it('lost the key race: different body gets 422', async () => {
    const f = setup();
    f.writer.create.mockRejectedValueOnce(new IdempotencyKeyConflictError());
    f.idempotency.get
      .mockResolvedValueOnce(undefined)
      .mockResolvedValueOnce(activeRecord({ requestHash: 'f'.repeat(64) }));
    expect(await failure(f, KEY)).toBeInstanceOf(IdempotencyKeyReusedError);
  });

  it('insufficient stock with a key: answers from the winning key before reporting 409', async () => {
    const f = setup();
    f.writer.create.mockRejectedValueOnce(new InsufficientStockError('A', 3, 'condition-image', 0));
    f.idempotency.get.mockResolvedValueOnce(undefined).mockResolvedValueOnce(activeRecord());
    f.orders.get.mockResolvedValueOnce({ ...expectedOrder, orderId: OTHER_ID });
    await expect(failure(f, KEY)).resolves.toMatchObject({ outcome: 'replayed', order: { orderId: OTHER_ID } });
  });

  it('insufficient stock with a key and no winner: 409 stands', async () => {
    const f = setup();
    f.writer.create.mockRejectedValueOnce(new InsufficientStockError('A', 3, 'condition-image', 0));
    expect(await failure(f, KEY)).toBeInstanceOf(InsufficientStockError);
    expect(f.idempotency.get).toHaveBeenCalledTimes(2);
  });
});
