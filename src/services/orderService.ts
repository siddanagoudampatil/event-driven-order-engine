/**
 * Order creation: idempotent replay, pricing and the single creation transaction, including
 * recovery from unknown outcomes.
 */

import { randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { orderCreatedOutboxRecord, reconcileShardFor } from '#src/domain/events';
import { aggregateLines, assertWithinTransactionLimit, priceLines } from '#src/domain/orderMath';
import {
  AmbiguousWriteError,
  DomainError,
  IdempotencyKeyConflictError,
  IdempotencyKeyReusedError,
  InsufficientStockError,
  InventoryContentionError,
  InventoryReadUnavailableError,
  OrderAlreadyExistsError,
  OrderNotCreatedError,
} from '#src/errors';
import type { Logger } from '#src/logger';
import {
  canonicalRequestHash,
  hashIdempotencyKey,
  isActive,
  type IdempotencyRepository,
} from '#src/repositories/idempotency';
import { isConnectionNotEstablished } from '#src/repositories/dynamoErrors';
import type { InventoryRepository } from '#src/repositories/inventory';
import { DEFAULT_RECONCILE_SHARDS, DEFAULT_RESERVATION_TIMEOUT_MS } from '#src/config';
import type { OrderCreationAttempt, OrderCreationWriter } from '#src/repositories/orderCreation';
import type { OrdersRepository } from '#src/repositories/orders';
import type { CreateOrderInput, IdempotencyRecord, Order, OrderCreationFields } from '#src/types';

/** The repositories, settings and test hooks OrderService is built from. */
export interface OrderServiceDeps {
  readonly inventory: InventoryRepository;
  readonly orders: OrdersRepository;
  readonly idempotency: IdempotencyRepository;
  readonly writer: OrderCreationWriter;
  readonly outboxPendingShards: number;
  readonly idempotencyTtlSeconds: number;
  /** createdAt + this = the reservation deadline. Defaults to the config default (15 min). */
  readonly reservationTimeoutMs?: number;
  /** Partitions of the ReconcileByDeadline index. Defaults to the config default. */
  readonly reconcileShards?: number;
  readonly newId?: () => string;
  readonly now?: () => Date;
}

/** Per-request inputs to createOrder that are not part of the order body. */
export interface CreateOrderContext {
  readonly log: Logger;
  /** Raw Idempotency-Key header value (already format-validated). Never logged or stored. */
  readonly idempotencyKey?: string;
  /** Called as soon as the orderId of the response is known, so request logs can include it. */
  readonly onOrderId?: (orderId: string) => void;
}

/** 'created' -> 201. 'replayed' -> 200: same key and body; returns the original order as it is now. */
export interface CreateOrderResult {
  readonly order: Order;
  readonly outcome: 'created' | 'replayed';
}

/** The hashed Idempotency-Key and the canonical hash of the request body it was sent with. */
interface KeyContext {
  readonly keyHash: string;
  readonly requestHash: string;
}

/** The fields fixed at creation, used to recognize this attempt's order in a later consistent read. */
const creationFields = (o: Order): OrderCreationFields => ({
  orderId: o.orderId,
  customerId: o.customerId,
  items: o.items,
  totalAmountCents: o.totalAmountCents,
  createdAt: o.createdAt,
});

/**
 * POST /orders:
 *   validate (route) -> [keyed: replay an active key] -> aggregate -> prices -> totals
 *   -> ONE transaction: reserve every product + order + outbox event (+ idempotency record) -> 201
 *
 * Nothing partial can commit, so there is no compensation path. When the outcome of the
 * transaction is unknown, a strongly consistent read resolves it; if it stays unknown the attempt
 * is logged with `reconcile: true` and nothing is released or re-attempted with new identifiers.
 */
export class OrderService {
  private readonly newId: () => string;
  private readonly now: () => Date;

  constructor(private readonly deps: OrderServiceDeps) {
    this.newId = deps.newId ?? randomUUID;
    this.now = deps.now ?? (() => new Date());
  }

  /**
   * Creates the order, or replays the order an active Idempotency-Key already points to.
   * Losing a keyed race, or an unknown write outcome, is resolved by reading what actually committed.
   */
  async createOrder(input: CreateOrderInput, ctx: CreateOrderContext): Promise<CreateOrderResult> {
    const lines = aggregateLines(input.items);
    assertWithinTransactionLimit(lines);

    const key: KeyContext | undefined =
      ctx.idempotencyKey === undefined
        ? undefined
        : { keyHash: hashIdempotencyKey(ctx.idempotencyKey), requestHash: canonicalRequestHash(input) };
    const log = key === undefined ? ctx.log : ctx.log.child({ idempotencyKeyHash: key.keyHash.slice(0, 16) });

    const now = this.now();
    const nowEpochSeconds = Math.floor(now.getTime() / 1000);

    if (key !== undefined) {
      const existing = await this.deps.idempotency.get(key.keyHash);
      if (existing !== undefined && isActive(existing, nowEpochSeconds)) {
        return this.replay(existing, key, ctx, log);
      }
    }

    // Prices are read before the transaction and are not part of it: a price change in between is
    // accepted. Unknown products fail here (404) before anything is written.
    const productIds = lines.map((l) => l.productId);
    const prices = await this.deps.inventory.getPrices(productIds).catch((err: unknown) => {
      // Never sent, and nothing has been written yet: answer 503 instead of an internal error.
      if (isConnectionNotEstablished(err)) throw new InventoryReadUnavailableError(productIds, { cause: err });
      throw err;
    });
    const { items, totalAmountCents } = priceLines(lines, prices);

    const orderId = this.newId();
    const timestamp = now.toISOString();
    const order: Order = {
      orderId,
      customerId: input.customerId,
      items,
      totalAmountCents,
      status: 'INVENTORY_RESERVED',
      createdAt: timestamp,
      updatedAt: timestamp,
    };
    const expiresAtEpochSeconds = nowEpochSeconds + this.deps.idempotencyTtlSeconds;
    const idempotency: IdempotencyRecord | undefined =
      key === undefined
        ? undefined
        : {
            keyHash: key.keyHash,
            requestHash: key.requestHash,
            orderId,
            createdAt: timestamp,
            expiresAt: new Date(expiresAtEpochSeconds * 1000).toISOString(),
            expiresAtEpochSeconds,
          };
    const attempt: OrderCreationAttempt = {
      order,
      lines,
      event: orderCreatedOutboxRecord(order, this.newId(), this.deps.outboxPendingShards),
      ...(idempotency !== undefined ? { idempotency } : {}),
      claimCutoffEpochSeconds: nowEpochSeconds,
      clientRequestToken: this.newId(),
      reconciliation: {
        reservationExpiresAt: new Date(
          now.getTime() + (this.deps.reservationTimeoutMs ?? DEFAULT_RESERVATION_TIMEOUT_MS),
        ).toISOString(),
        reconcileShard: reconcileShardFor(orderId, this.deps.reconcileShards ?? DEFAULT_RECONCILE_SHARDS),
      },
    };
    const attemptLog = log.child({ orderId, eventId: attempt.event.eventId });

    try {
      await this.deps.writer.create(attempt);
    } catch (err) {
      if (err instanceof IdempotencyKeyConflictError && key !== undefined) {
        return this.resolveKeyWinner(key, nowEpochSeconds, ctx, log, err);
      }
      if (err instanceof InsufficientStockError && key !== undefined) {
        // The winner of a keyed race may have taken the last unit: answer from its record first.
        const winner = await this.deps.idempotency.get(key.keyHash);
        if (winner !== undefined && isActive(winner, nowEpochSeconds)) return this.replay(winner, key, ctx, log);
        throw err;
      }
      if (err instanceof AmbiguousWriteError || err instanceof OrderAlreadyExistsError) {
        return this.resolveUnknownOutcome(attempt, key, nowEpochSeconds, err, ctx, attemptLog);
      }
      if (!(err instanceof DomainError)) {
        // Unclassified (e.g. a bug or SDK surprise): never assume it did not commit.
        const ambiguous = new AmbiguousWriteError('createOrder', attempt.lines.map((l) => l.productId), { cause: err });
        return this.resolveUnknownOutcome(attempt, key, nowEpochSeconds, ambiguous, ctx, attemptLog);
      }
      throw err;
    }

    ctx.onOrderId?.(orderId);
    attemptLog.info({ totalAmountCents, items: items.length }, 'order created');
    return { order, outcome: 'created' };
  }

  /** Same key: same body -> the original order (current state); different body -> 422. */
  private async replay(
    record: IdempotencyRecord,
    key: KeyContext,
    ctx: CreateOrderContext,
    log: Logger,
  ): Promise<CreateOrderResult> {
    if (record.requestHash !== key.requestHash) {
      log.info('idempotency key reused with a different body');
      throw new IdempotencyKeyReusedError();
    }
    ctx.onOrderId?.(record.orderId);
    const order = await this.deps.orders.get(record.orderId, { consistent: true });
    if (order === undefined) {
      // The record and its order are written in one transaction, so this indicates data loss.
      log.error({ reconcile: true, orderId: record.orderId }, 'idempotency record points to a missing order');
      throw new OrderNotCreatedError(record.orderId, 'unknown');
    }
    log.info({ orderId: record.orderId }, 'idempotent replay');
    return { order, outcome: 'replayed' };
  }

  /** Answers a request that lost the race for its key, from the winning request's record. */
  private async resolveKeyWinner(
    key: KeyContext,
    nowEpochSeconds: number,
    ctx: CreateOrderContext,
    log: Logger,
    cause: unknown,
  ): Promise<CreateOrderResult> {
    const winner = await this.deps.idempotency.get(key.keyHash);
    if (winner !== undefined && isActive(winner, nowEpochSeconds)) return this.replay(winner, key, ctx, log);
    // The holder expired between our condition check and this read: nothing was written; retryable.
    throw new InventoryContentionError([], 'idempotency key changed state during the request', { cause });
  }

  /**
   * The transaction may or may not have committed (AmbiguousWriteError), or the orderId already
   * exists (OrderAlreadyExistsError). Committed only if a strongly consistent read finds an order
   * whose creation fields equal this attempt's. A missing item does not prove failure.
   */
  private async resolveUnknownOutcome(
    attempt: OrderCreationAttempt,
    key: KeyContext | undefined,
    nowEpochSeconds: number,
    cause: AmbiguousWriteError | OrderAlreadyExistsError,
    ctx: CreateOrderContext,
    log: Logger,
  ): Promise<CreateOrderResult> {
    const { order } = attempt;
    let stored: Order | undefined;
    try {
      stored = await this.deps.orders.get(order.orderId, { consistent: true });
    } catch (readErr) {
      log.error({ err: readErr }, 'consistent read to resolve order creation failed');
    }
    if (stored !== undefined && isDeepStrictEqual(creationFields(stored), creationFields(order))) {
      ctx.onOrderId?.(order.orderId);
      log.warn({ err: cause }, 'order creation reported an error but the order is committed');
      return { order: stored, outcome: 'created' };
    }
    if (cause instanceof OrderAlreadyExistsError && stored !== undefined) {
      // A different order holds this id: our transaction was cancelled, nothing of ours committed.
      throw new OrderNotCreatedError(order.orderId, 'not-committed', { cause });
    }
    if (key !== undefined) {
      try {
        const winner = await this.deps.idempotency.get(key.keyHash);
        // Another request owns the active key, so our transaction's key condition cannot pass.
        if (winner !== undefined && isActive(winner, nowEpochSeconds) && winner.orderId !== order.orderId) {
          return await this.replay(winner, key, ctx, log);
        }
      } catch (readErr) {
        if (readErr instanceof IdempotencyKeyReusedError) throw readErr;
        log.error({ err: readErr }, 'consistent read of idempotency record failed');
      }
    }
    log.error(
      {
        err: cause,
        reconcile: true,
        operation: 'createOrder',
        products: attempt.lines,
        clientRequestToken: attempt.clientRequestToken,
      },
      'order creation outcome unknown; transaction may still commit as a whole',
    );
    throw new OrderNotCreatedError(order.orderId, 'unknown', { cause });
  }
}
