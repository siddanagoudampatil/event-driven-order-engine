import { describe, expect, it, vi } from 'vitest';
import type { ReservationLine } from '../../src/domain/orderMath';
import {
  AmbiguousWriteError,
  InsufficientStockError,
  OrderNotCreatedError,
  WriteRejectedError,
} from '../../src/errors';
import { NoopOrderEventsPublisher } from '../../src/events/publisher';
import { createLogger } from '../../src/logger';
import type { InventoryRepository } from '../../src/repositories/inventory';
import { OrderAlreadyExistsError, type OrdersRepository } from '../../src/repositories/orders';
import { OrderService } from '../../src/services/orderService';
import type { Order } from '../../src/types';

const ORDER_ID = '11111111-1111-4111-8111-111111111111';
const NOW = new Date('2026-01-01T00:00:00.000Z');
const log = createLogger('silent');

interface Fakes {
  inventory: InventoryRepository & {
    reserve: ReturnType<typeof vi.fn<(items: readonly ReservationLine[]) => Promise<void>>>;
    release: ReturnType<typeof vi.fn<(items: readonly ReservationLine[]) => Promise<void>>>;
  };
  orders: OrdersRepository & {
    create: ReturnType<typeof vi.fn<(order: Order) => Promise<void>>>;
    get: ReturnType<typeof vi.fn<(id: string, o?: { consistent?: boolean }) => Promise<Order | undefined>>>;
  };
  service: OrderService;
}

function setup(): Fakes {
  const inventory = {
    getPrices: vi.fn(async (ids: readonly string[]) => new Map(ids.map((id) => [id, id === 'A' ? 1999 : 500]))),
    reserve: vi.fn<(items: readonly ReservationLine[]) => Promise<void>>(async () => undefined),
    release: vi.fn<(items: readonly ReservationLine[]) => Promise<void>>(async () => undefined),
  };
  const orders = {
    create: vi.fn<(order: Order) => Promise<void>>(async () => undefined),
    get: vi.fn<(id: string, o?: { consistent?: boolean }) => Promise<Order | undefined>>(async () => undefined),
  };
  const service = new OrderService({
    inventory,
    orders,
    publisher: new NoopOrderEventsPublisher(),
    newId: () => ORDER_ID,
    now: () => NOW,
  });
  return { inventory, orders, service };
}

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

async function failure(f: Fakes): Promise<unknown> {
  return f.service.createOrder(input, { log }).catch((e: unknown) => e);
}

describe('OrderService.createOrder happy path', () => {
  it('aggregates duplicates, prices server-side, reserves, then writes the order', async () => {
    const f = setup();
    const onOrderId = vi.fn();
    const order = await f.service.createOrder(input, { log, onOrderId });
    expect(order).toEqual(expectedOrder);
    expect(f.inventory.reserve).toHaveBeenCalledWith(expectedLines);
    expect(f.orders.create).toHaveBeenCalledWith(expectedOrder);
    expect(onOrderId).toHaveBeenCalledWith(ORDER_ID);
    expect(f.inventory.reserve.mock.invocationCallOrder[0]).toBeLessThan(
      f.orders.create.mock.invocationCallOrder[0] ?? 0,
    );
  });

  it('does not write an order when stock is insufficient', async () => {
    const f = setup();
    f.inventory.reserve.mockRejectedValueOnce(new InsufficientStockError('B', 2, 'condition-image', 0));
    expect(await failure(f)).toBeInstanceOf(InsufficientStockError);
    expect(f.orders.create).not.toHaveBeenCalled();
    expect(f.inventory.release).not.toHaveBeenCalled();
  });

  it('does not write an order or release after an ambiguous reservation', async () => {
    const f = setup();
    f.inventory.reserve.mockRejectedValueOnce(new AmbiguousWriteError('reserve', ['A', 'B']));
    expect(await failure(f)).toBeInstanceOf(AmbiguousWriteError);
    expect(f.orders.create).not.toHaveBeenCalled();
    expect(f.inventory.release).not.toHaveBeenCalled();
  });
});

describe('definite order-write failure: compensate once', () => {
  it('releases the exact reserved lines when DynamoDB rejected the write', async () => {
    const f = setup();
    f.orders.create.mockRejectedValueOnce(new WriteRejectedError('createOrder', ['A', 'B'], 'ValidationException'));
    const err = await failure(f);
    expect(err).toBeInstanceOf(OrderNotCreatedError);
    expect(err).toMatchObject({ reservation: 'released' });
    expect(f.inventory.release).toHaveBeenCalledTimes(1);
    expect(f.inventory.release).toHaveBeenCalledWith(expectedLines);
    expect(f.orders.get).not.toHaveBeenCalled();
  });

  it('reports the reservation as retained when the single release attempt fails', async () => {
    const f = setup();
    f.orders.create.mockRejectedValueOnce(new WriteRejectedError('createOrder', ['A'], 'ValidationException'));
    f.inventory.release.mockRejectedValueOnce(new AmbiguousWriteError('release', ['A', 'B']));
    expect(await failure(f)).toMatchObject({ reservation: 'retained-for-reconciliation' });
    expect(f.inventory.release).toHaveBeenCalledTimes(1);
  });

  it('releases when the id is held by a different stored order (our write did not commit)', async () => {
    const f = setup();
    f.orders.create.mockRejectedValueOnce(new OrderAlreadyExistsError(ORDER_ID));
    f.orders.get.mockResolvedValueOnce({ ...expectedOrder, customerId: 'someone-else' });
    expect(await failure(f)).toMatchObject({ reservation: 'released' });
    expect(f.inventory.release).toHaveBeenCalledTimes(1);
  });
});

describe('ambiguous order-write failure: verify with a consistent read', () => {
  it('returns the order when a strongly consistent read finds a matching stored order', async () => {
    const f = setup();
    f.orders.create.mockRejectedValueOnce(new AmbiguousWriteError('createOrder', ['A', 'B']));
    // Stored copy is equal in value but a different object, with keys in a different order.
    const { status, ...rest } = expectedOrder;
    f.orders.get.mockResolvedValueOnce({ status, ...structuredClone(rest) });
    const order = await f.service.createOrder(input, { log });
    expect(order).toEqual(expectedOrder);
    expect(f.orders.get).toHaveBeenCalledWith(ORDER_ID, { consistent: true });
    expect(f.inventory.release).not.toHaveBeenCalled();
  });

  it('treats an OrderAlreadyExists whose stored item matches as committed', async () => {
    const f = setup();
    f.orders.create.mockRejectedValueOnce(new OrderAlreadyExistsError(ORDER_ID));
    f.orders.get.mockResolvedValueOnce(structuredClone(expectedOrder));
    await expect(f.service.createOrder(input, { log })).resolves.toEqual(expectedOrder);
    expect(f.inventory.release).not.toHaveBeenCalled();
  });

  it.each<[string, (f: Fakes) => void]>([
    ['no order is found (a missing item does not prove failure)', (f) => f.orders.get.mockResolvedValueOnce(undefined)],
    ['the verification read fails', (f) => f.orders.get.mockRejectedValueOnce(new Error('read timeout'))],
    [
      'the stored order does not match',
      (f) => f.orders.get.mockResolvedValueOnce({ ...expectedOrder, totalAmountCents: 1 }),
    ],
  ])('retains the reservation when %s', async (_name, arrange) => {
    const f = setup();
    f.orders.create.mockRejectedValueOnce(new AmbiguousWriteError('createOrder', ['A', 'B']));
    arrange(f);
    const err = await failure(f);
    expect(err).toBeInstanceOf(OrderNotCreatedError);
    expect(err).toMatchObject({ reservation: 'retained-for-reconciliation' });
    expect(f.orders.get).toHaveBeenCalledWith(ORDER_ID, { consistent: true });
    expect(f.inventory.release).not.toHaveBeenCalled();
  });

  it('treats an unexpected (unclassified) write error as ambiguous, not definite', async () => {
    const f = setup();
    f.orders.create.mockRejectedValueOnce(new TypeError('something odd'));
    expect(await failure(f)).toMatchObject({ reservation: 'retained-for-reconciliation' });
    expect(f.inventory.release).not.toHaveBeenCalled();
  });

  it('treats OrderAlreadyExists with no readable item as unresolved', async () => {
    const f = setup();
    f.orders.create.mockRejectedValueOnce(new OrderAlreadyExistsError(ORDER_ID));
    f.orders.get.mockResolvedValueOnce(undefined);
    expect(await failure(f)).toMatchObject({ reservation: 'retained-for-reconciliation' });
    expect(f.inventory.release).not.toHaveBeenCalled();
  });
});
