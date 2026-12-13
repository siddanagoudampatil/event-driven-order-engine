import { randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { aggregateLines, assertWithinTransactionLimit, priceLines, type ReservationLine } from '../domain/orderMath';
import { AmbiguousWriteError, OrderNotCreatedError, WriteRejectedError } from '../errors';
import type { OrderEventsPublisher } from '../events/publisher';
import type { Logger } from '../logger';
import type { InventoryRepository } from '../repositories/inventory';
import { OrderAlreadyExistsError, type OrdersRepository } from '../repositories/orders';
import type { CreateOrderInput, Order } from '../types';

export interface OrderServiceDeps {
  readonly inventory: InventoryRepository;
  readonly orders: OrdersRepository;
  readonly publisher: OrderEventsPublisher;
  readonly newId?: () => string;
  readonly now?: () => Date;
}

export interface CreateOrderContext {
  readonly log: Logger;
  /** Called as soon as the server-generated orderId exists, so request logs can include it. */
  readonly onOrderId?: (orderId: string) => void;
}

/** Result of resolving an order write whose outcome was not immediately known. */
export type WriteResolution =
  | { readonly committed: true; readonly order: Order }
  | { readonly committed: false; readonly definite: true }
  | { readonly committed: 'unknown'; readonly reason: string };

/**
 * POST /orders flow:
 *   validate (route) -> aggregate duplicates -> look up prices -> compute totals
 *   -> reserve (guarded atomic update) -> write order (conditional put) -> 201
 *
 * Failure policy: the reservation is released ONLY when the order write is known not to have
 * committed. If the outcome cannot be established, the reservation is retained and logged for
 * reconciliation. That can strand stock (units reserved for an order that does not exist) but can
 * never oversell (an order that exists without reserved units).
 */
export class OrderService {
  private readonly newId: () => string;
  private readonly now: () => Date;

  constructor(private readonly deps: OrderServiceDeps) {
    this.newId = deps.newId ?? randomUUID;
    this.now = deps.now ?? (() => new Date());
  }

  async createOrder(input: CreateOrderInput, ctx: CreateOrderContext): Promise<Order> {
    const lines = aggregateLines(input.items);
    assertWithinTransactionLimit(lines);

    // Prices are read before reserving and are not part of the reservation transaction: a price
    // change between the two is accepted for this milestone. Unknown products fail here (404)
    // before anything is reserved.
    const prices = await this.deps.inventory.getPrices(lines.map((l) => l.productId));
    const { items, totalAmountCents } = priceLines(lines, prices);

    const orderId = this.newId();
    ctx.onOrderId?.(orderId);
    const log = ctx.log.child({ orderId });
    const timestamp = this.now().toISOString();
    const order: Order = {
      orderId,
      customerId: input.customerId,
      items,
      totalAmountCents,
      status: 'INVENTORY_RESERVED',
      createdAt: timestamp,
      updatedAt: timestamp,
    };

    try {
      await this.deps.inventory.reserve(lines);
    } catch (err) {
      if (err instanceof AmbiguousWriteError) {
        log.error(
          { err, reconcile: true, operation: 'reserve', products: lines },
          'reservation outcome unknown; units may be reserved without an order',
        );
      }
      throw err;
    }

    try {
      await this.deps.orders.create(order);
    } catch (writeErr) {
      const resolution = await this.resolveFailedOrderWrite(order, writeErr, log);
      if (resolution.committed === true) {
        log.warn({ err: writeErr }, 'order write reported an error but the order is committed');
        return this.finish(resolution.order, log);
      }
      if (resolution.committed === false) {
        const released = await this.compensate(lines, log);
        throw new OrderNotCreatedError(
          orderId,
          released ? 'released' : 'retained-for-reconciliation',
          { cause: writeErr },
        );
      }
      log.error(
        { err: writeErr, reconcile: true, operation: 'createOrder', products: lines, reason: resolution.reason },
        'order write outcome unknown; reservation retained for reconciliation',
      );
      throw new OrderNotCreatedError(orderId, 'retained-for-reconciliation', { cause: writeErr });
    }

    return this.finish(order, log);
  }

  private async finish(order: Order, log: Logger): Promise<Order> {
    // Milestone 1 publisher is a no-op. TODO(milestone 2): outbox instead of publish-after-write.
    await this.deps.publisher.orderCreated(order);
    log.info({ totalAmountCents: order.totalAmountCents, items: order.items.length }, 'order created');
    return order;
  }

  /**
   * Decide whether a failed order write committed.
   * - WriteRejectedError: DynamoDB rejected the request before writing => not committed.
   * - OrderAlreadyExistsError: this request wrote nothing; if the stored item is our exact order
   *   it was committed (e.g. by an earlier attempt), otherwise another item holds the id => ours
   *   was not committed.
   * - AmbiguousWriteError / anything else: committed only if a strongly consistent read returns
   *   an order equal to the one attempted. A missing item does NOT prove failure (the write may
   *   still be in flight), and a failed read proves nothing.
   */
  async resolveFailedOrderWrite(order: Order, writeErr: unknown, log: Logger): Promise<WriteResolution> {
    if (writeErr instanceof WriteRejectedError) return { committed: false, definite: true };

    let stored: Order | undefined;
    try {
      stored = await this.deps.orders.get(order.orderId, { consistent: true });
    } catch (readErr) {
      log.error({ err: readErr }, 'consistent read to resolve order write failed');
      return { committed: 'unknown', reason: 'verification read failed' };
    }

    const matches = stored !== undefined && isDeepStrictEqual(stored, order);
    if (matches && stored !== undefined) return { committed: true, order: stored };

    if (writeErr instanceof OrderAlreadyExistsError) {
      return stored === undefined
        ? { committed: 'unknown', reason: 'conditional check failed but no item found' }
        : { committed: false, definite: true };
    }
    return {
      committed: 'unknown',
      reason: stored === undefined ? 'order not found after ambiguous write' : 'stored order differs from attempted order',
    };
  }

  /** One release attempt. Returns true only if the release is confirmed. */
  private async compensate(lines: readonly ReservationLine[], log: Logger): Promise<boolean> {
    try {
      await this.deps.inventory.release(lines);
      log.warn({ products: lines }, 'order write failed; reservation released');
      return true;
    } catch (err) {
      log.error(
        { err, reconcile: true, operation: 'release', products: lines, ambiguous: err instanceof AmbiguousWriteError },
        'compensation failed; reservation retained for reconciliation',
      );
      return false;
    }
  }
}
