/**
 * Writes a new order, its stock reservations, its ORDER_CREATED event and its idempotency record
 * in one transaction.
 */

import type { DynamoDBDocumentClient, TransactWriteCommandInput } from '@aws-sdk/lib-dynamodb';
import type { TxRetryPolicy } from '#src/config';
import type { ReservationLine } from '#src/domain/orderMath';
import {
  IdempotencyKeyConflictError,
  OrderAlreadyExistsError,
  TooManyItemsError,
  WriteRejectedError,
} from '#src/errors';
import {
  DYNAMODB_TRANSACTION_ITEM_LIMIT,
  MAX_DISTINCT_PRODUCTS_PER_ORDER,
  type IdempotencyRecord,
  type Order,
  type OutboxRecord,
} from '#src/types';
import { explainInventoryConditionFailure, inventoryUpdateAction } from './inventoryActions';
import { executeTransaction, TransactionCancelledError, type ExecuteOptions } from './transactions';

/** Table names the order-creation transaction writes to. */
export interface OrderCreationTables {
  readonly inventory: string;
  readonly orders: string;
  readonly outbox: string;
  readonly idempotency: string;
}

/**
 * Everything one creation attempt writes, fixed before the first send. Retries of this attempt
 * reuse it unchanged (same ids, timestamps, expiry, cutoff and ClientRequestToken).
 */
export interface OrderCreationAttempt {
  readonly order: Order;
  /** Aggregated: one line per distinct product. */
  readonly lines: readonly ReservationLine[];
  readonly event: OutboxRecord;
  readonly idempotency?: IdempotencyRecord;
  /** A key may be claimed only if absent or `expiresAtEpochSeconds <= cutoff` (logically expired). */
  readonly claimCutoffEpochSeconds: number;
  readonly clientRequestToken: string;
  /**
   * Reconciliation keys stored with the order (never part of the API view). The order enters the
   * ReconcileByDeadline index at its reservation deadline. Always set by OrderService.
   */
  readonly reconciliation?: { readonly reservationExpiresAt: string; readonly reconcileShard: string };
}

/** What each transaction action wrote, index-aligned with TransactItems, for mapping cancellation reasons. */
export type CreationAction =
  | { readonly kind: 'inventory'; readonly line: ReservationLine }
  | { readonly kind: 'order' }
  | { readonly kind: 'outbox' }
  | { readonly kind: 'idempotency' };

/**
 * One TransactWriteItems for the whole order:
 *   [0..n-1] guarded reserve per distinct product   (available >= :q)
 *   [n]      Put order, status INVENTORY_RESERVED   (attribute_not_exists(orderId)),
 *            with reservationExpiresAt and the ReconcileByDeadline keys
 *   [n+1]    Put outbox ORDER_CREATED (pending)     (attribute_not_exists(eventId))
 *   [n+2]    Put idempotency record, if keyed       (absent OR logically expired)
 * All or nothing: no partial order, reservation or event can ever commit.
 */
export function buildOrderCreationTransaction(
  tables: OrderCreationTables,
  attempt: OrderCreationAttempt,
): { input: TransactWriteCommandInput & { ClientRequestToken: string }; actions: CreationAction[] } {
  if (attempt.lines.length > MAX_DISTINCT_PRODUCTS_PER_ORDER) {
    throw new TooManyItemsError(attempt.lines.length, MAX_DISTINCT_PRODUCTS_PER_ORDER);
  }
  const now = attempt.order.createdAt;
  const actions: CreationAction[] = [];
  const items: NonNullable<TransactWriteCommandInput['TransactItems']> = [];

  for (const line of attempt.lines) {
    actions.push({ kind: 'inventory', line });
    items.push(inventoryUpdateAction(tables.inventory, 'reserve', line, now));
  }
  actions.push({ kind: 'order' });
  const rec = attempt.reconciliation;
  items.push({
    Put: {
      TableName: tables.orders,
      Item:
        rec === undefined
          ? attempt.order
          : { ...attempt.order, ...rec, reconcileAt: rec.reservationExpiresAt },
      ConditionExpression: 'attribute_not_exists(orderId)',
    },
  });
  actions.push({ kind: 'outbox' });
  items.push({
    Put: {
      TableName: tables.outbox,
      Item: attempt.event,
      ConditionExpression: 'attribute_not_exists(eventId)',
    },
  });
  if (attempt.idempotency !== undefined) {
    actions.push({ kind: 'idempotency' });
    items.push({
      Put: {
        TableName: tables.idempotency,
        Item: attempt.idempotency,
        ConditionExpression: 'attribute_not_exists(keyHash) OR expiresAtEpochSeconds <= :cutoff',
        ExpressionAttributeValues: { ':cutoff': attempt.claimCutoffEpochSeconds },
        ReturnValuesOnConditionCheckFailure: 'ALL_OLD',
      },
    });
  }
  if (items.length > DYNAMODB_TRANSACTION_ITEM_LIMIT) {
    throw new TooManyItemsError(attempt.lines.length, MAX_DISTINCT_PRODUCTS_PER_ORDER);
  }
  return { input: { ClientRequestToken: attempt.clientRequestToken, TransactItems: items }, actions };
}

export interface OrderCreationWriter {
  /**
   * Commits the attempt or throws (nothing partial is ever written):
   * - InsufficientStockError / ProductNotFoundError / MalformedInventoryError: a reserve action's
   *   condition failed, classified from its cancellation reason;
   * - IdempotencyKeyConflictError: the key is held by an active record;
   * - OrderAlreadyExistsError: the orderId exists;
   * - InventoryContentionError: retry budget exhausted (503);
   * - WriteRejectedError: rejected or unexplained cancellation (never 409);
   * - AmbiguousWriteError: outcome unknown.
   */
  create(attempt: OrderCreationAttempt): Promise<void>;
}

/** OrderCreationWriter backed by a DynamoDB transaction. */
export class DynamoOrderCreationWriter implements OrderCreationWriter {
  constructor(
    private readonly clients: { readonly docNoRetry: DynamoDBDocumentClient },
    private readonly tables: OrderCreationTables,
    private readonly policy: TxRetryPolicy,
    private readonly readInventoryRaw: (productId: string) => Promise<Record<string, unknown> | undefined>,
    private readonly execOptions: Pick<ExecuteOptions, 'sleep' | 'random' | 'onRetry'> = {},
  ) {}

  /**
   * Runs the creation transaction and turns a definitive cancellation into the matching domain error.
   * Every retry resends the identical transaction, so one attempt can commit at most one order.
   */
  async create(attempt: OrderCreationAttempt): Promise<void> {
    const { input, actions } = buildOrderCreationTransaction(this.tables, attempt);
    try {
      await executeTransaction(this.clients.docNoRetry, input, {
        operation: 'createOrder',
        productIds: attempt.lines.map((l) => l.productId),
        policy: this.policy,
        ...this.execOptions,
      });
    } catch (err) {
      if (err instanceof TransactionCancelledError) throw await this.explain(err, actions, attempt);
      throw err;
    }
  }

  /**
   * Maps index-aligned cancellation reasons to the action that failed. Nothing was written when
   * this runs, so every error it returns describes a request that committed nothing.
   */
  private async explain(
    err: TransactionCancelledError,
    actions: readonly CreationAction[],
    attempt: OrderCreationAttempt,
  ): Promise<Error> {
    const ids = attempt.lines.map((l) => l.productId);
    const reasons = err.reasons;
    if (reasons === undefined) {
      return new WriteRejectedError('createOrder', ids, 'transaction cancelled without per-action reasons', {
        cause: err,
      });
    }
    /** The index of the action of `kind` whose condition failed, or -1. */
    const failed = (kind: CreationAction['kind']) =>
      actions.findIndex((a, i) => a.kind === kind && reasons[i]?.Code === 'ConditionalCheckFailed');

    // The key is checked first: a keyed loser must be answered from the winner's record.
    if (failed('idempotency') >= 0) return new IdempotencyKeyConflictError({ cause: err });
    if (failed('order') >= 0) return new OrderAlreadyExistsError(attempt.order.orderId, { cause: err });
    const inv = failed('inventory');
    const invAction = actions[inv];
    if (invAction?.kind === 'inventory') {
      return explainInventoryConditionFailure(
        'reserve',
        'createOrder',
        invAction.line,
        reasons[inv]?.Item,
        this.readInventoryRaw,
        err,
      );
    }
    if (failed('outbox') >= 0) return new WriteRejectedError('createOrder', ids, 'outbox eventId collision', { cause: err });
    return new WriteRejectedError(
      'createOrder',
      ids,
      `transaction cancelled: ${reasons.map((r) => r.Code ?? 'None').join(',')}`,
      { cause: err },
    );
  }
}
