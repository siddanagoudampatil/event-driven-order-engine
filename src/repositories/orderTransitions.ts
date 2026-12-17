import {
  UpdateCommand,
  type DynamoDBDocumentClient,
  type TransactWriteCommandInput,
  type UpdateCommandInput,
} from '@aws-sdk/lib-dynamodb';
import { randomUUID } from 'node:crypto';
import type { TxRetryPolicy } from '#src/config';
import { orderCancelledOutboxRecord, reconcileShardFor } from '#src/domain/events';
import { WriteRejectedError } from '#src/errors';
import type { Order } from '#src/types';
import { errorName } from './dynamoErrors';
import { inventoryUpdateAction } from './inventoryActions';
import { executeTransaction, TransactionCancelledError, type ExecuteOptions } from './transactions';

/**
 * Status transitions after creation, as conditional writes (see src/domain/orderLifecycle.ts).
 * Every write conditions on the order's current status, so the worker and the reconciler can race:
 * exactly one write leaves a status, and the loser's condition fails with nothing written.
 */

type TransactItems = NonNullable<TransactWriteCommandInput['TransactItems']>;

export const RESERVATION_EXPIRED = 'RESERVATION_EXPIRED';

/** Table names the transition writes touch. */
export interface TransitionTables {
  readonly inventory: string;
  readonly orders: string;
  readonly outbox: string;
}

/** Deadlines and shard counts the transition writes need. */
export interface TransitionSettings {
  /** The reconciler looks at a PAYMENT_PENDING order this long after the claim. */
  readonly paymentPendingTimeoutMs: number;
  readonly reconcileShards: number;
  readonly outboxPendingShards: number;
}

/** Leaving a live status also leaves the ReconcileByDeadline index. */
const LEAVE_INDEX = 'REMOVE reconcileShard, reconcileAt';

/**
 * INVENTORY_RESERVED -> PAYMENT_PENDING, before the provider is called. Refused once the reservation
 * deadline has passed. Orders created before milestone 3 have no deadline and no shard: they may be
 * claimed, and the claim puts them in the index so a stuck payment is still found.
 */
export function buildClaimInput(
  table: string,
  order: Pick<Order, 'orderId'>,
  now: string,
  settings: Pick<TransitionSettings, 'paymentPendingTimeoutMs' | 'reconcileShards'>,
): UpdateCommandInput {
  return {
    TableName: table,
    Key: { orderId: order.orderId },
    UpdateExpression:
      'SET #s = :pending, paymentClaimedAt = :now, updatedAt = :now, reconcileAt = :checkAt, ' +
      'reconcileShard = if_not_exists(reconcileShard, :shard)',
    ConditionExpression: '#s = :reserved AND (attribute_not_exists(reservationExpiresAt) OR reservationExpiresAt > :now)',
    ExpressionAttributeNames: { '#s': 'status' },
    ExpressionAttributeValues: {
      ':pending': 'PAYMENT_PENDING',
      ':reserved': 'INVENTORY_RESERVED',
      ':now': now,
      ':checkAt': new Date(new Date(now).getTime() + settings.paymentPendingTimeoutMs).toISOString(),
      ':shard': reconcileShardFor(order.orderId, settings.reconcileShards),
    },
  };
}

/** PAYMENT_PENDING -> PAID. One Update; the worker adds its ProcessedEvents Put before it. */
export function paidAction(table: string, orderId: string, paymentReference: string, now: string): TransactItems[number] {
  return {
    Update: {
      TableName: table,
      Key: { orderId },
      UpdateExpression: `SET #s = :paid, paidAt = :now, paymentReference = :ref, updatedAt = :now ${LEAVE_INDEX}`,
      ConditionExpression: '#s = :pending',
      ExpressionAttributeNames: { '#s': 'status' },
      ExpressionAttributeValues: { ':paid': 'PAID', ':pending': 'PAYMENT_PENDING', ':now': now, ':ref': paymentReference },
    },
  };
}

/**
 * Which status a cancellation leaves: PAYMENT_PENDING, or INVENTORY_RESERVED past its reservation
 * deadline.
 */
export type CancelFrom = 'PAYMENT_PENDING' | 'EXPIRED_RESERVATION';

/**
 * -> CANCELLED: the order update, one guarded release per line, and the ORDER_CANCELLED outbox
 * event, all in the caller's transaction. The status condition makes the release happen at most
 * once; the event id is derived from the orderId, so a retry cannot add a second event.
 *   order (1) + lines (<= 97) + outbox (1) <= 99 actions.
 */
export function cancellationActions(
  tables: TransitionTables,
  order: Pick<Order, 'orderId' | 'customerId' | 'items'>,
  from: CancelFrom,
  cancelReason: string,
  now: string,
  outboxPendingShards: number,
): TransactItems {
  const condition =
    from === 'PAYMENT_PENDING'
      ? { expr: '#s = :pending', values: { ':pending': 'PAYMENT_PENDING' } }
      : { expr: '#s = :reserved AND reservationExpiresAt <= :now', values: { ':reserved': 'INVENTORY_RESERVED' } };
  return [
    {
      Update: {
        TableName: tables.orders,
        Key: { orderId: order.orderId },
        UpdateExpression: `SET #s = :cancelled, cancelledAt = :now, cancelReason = :reason, updatedAt = :now ${LEAVE_INDEX}`,
        ConditionExpression: condition.expr,
        ExpressionAttributeNames: { '#s': 'status' },
        ExpressionAttributeValues: { ':cancelled': 'CANCELLED', ':now': now, ':reason': cancelReason, ...condition.values },
      },
    },
    ...order.items.map((item) =>
      inventoryUpdateAction(tables.inventory, 'release', { productId: item.productId, quantity: item.quantity }, now),
    ),
    {
      Put: {
        TableName: tables.outbox,
        Item: orderCancelledOutboxRecord(order, cancelReason, now, outboxPendingShards),
        ConditionExpression: 'attribute_not_exists(eventId)',
      },
    },
  ];
}

/** INVENTORY_RESERVED -> CANCELLED (RESERVATION_EXPIRED), by the reconciler or the worker. */
export function buildExpiryCancellation(
  tables: TransitionTables,
  order: Pick<Order, 'orderId' | 'customerId' | 'items'>,
  now: string,
  outboxPendingShards: number,
  clientRequestToken: string,
): TransactWriteCommandInput & { ClientRequestToken: string } {
  return {
    ClientRequestToken: clientRequestToken,
    TransactItems: cancellationActions(tables, order, 'EXPIRED_RESERVATION', RESERVATION_EXPIRED, now, outboxPendingShards),
  };
}

/** The provider's definitive answer for a PAYMENT_PENDING order, applied by the reconciler. */
export type PaymentResolution =
  | { readonly outcome: 'PAID'; readonly paymentReference: string }
  | { readonly outcome: 'CANCELLED'; readonly cancelReason: string };

/** The transaction that applies the provider's definitive answer to a PAYMENT_PENDING order. */
export function buildPaymentResolution(
  tables: TransitionTables,
  order: Pick<Order, 'orderId' | 'customerId' | 'items'>,
  resolution: PaymentResolution,
  now: string,
  outboxPendingShards: number,
  clientRequestToken: string,
): TransactWriteCommandInput & { ClientRequestToken: string } {
  return {
    ClientRequestToken: clientRequestToken,
    TransactItems:
      resolution.outcome === 'PAID'
        ? [paidAction(tables.orders, order.orderId, resolution.paymentReference, now)]
        : cancellationActions(tables, order, 'PAYMENT_PENDING', resolution.cancelReason, now, outboxPendingShards),
  };
}

/** Moves a PAYMENT_PENDING order's next check later, only if nobody changed it since it was read. */
export function buildRescheduleInput(table: string, orderId: string, seenReconcileAt: string, nextAt: string): UpdateCommandInput {
  return {
    TableName: table,
    Key: { orderId },
    UpdateExpression: 'SET reconcileAt = :next',
    ConditionExpression: '#s = :pending AND reconcileAt = :seen',
    ExpressionAttributeNames: { '#s': 'status' },
    ExpressionAttributeValues: { ':next': nextAt, ':pending': 'PAYMENT_PENDING', ':seen': seenReconcileAt },
  };
}

/**
 * 'applied': this write changed the order; 'conflict': its status condition failed and nothing was
 * written.
 */
export type TransitionResult = 'applied' | 'conflict';

/** Claim and expiry cancellation, as the payment worker uses them. */
export interface PaymentClaimRepository {
  /** INVENTORY_RESERVED -> PAYMENT_PENDING. 'conflict': not INVENTORY_RESERVED, or past its deadline. */
  claim(order: Order, now: string): Promise<TransitionResult>;
  /** INVENTORY_RESERVED -> CANCELLED (RESERVATION_EXPIRED). 'conflict': not reserved, or not yet expired. */
  cancelExpired(order: Order, now: string): Promise<TransitionResult>;
}

/** Everything the reconciler writes. */
export interface ReconciliationWriter {
  /** INVENTORY_RESERVED -> CANCELLED once the reservation deadline has passed. */
  cancelExpired(order: Order, now: string): Promise<TransitionResult>;
  /** PAYMENT_PENDING -> PAID or CANCELLED, from the provider's answer. */
  resolvePayment(order: Order, resolution: PaymentResolution, now: string): Promise<TransitionResult>;
  /** Moves a PAYMENT_PENDING order's next check to `nextAt`. */
  reschedule(orderId: string, seenReconcileAt: string, nextAt: string): Promise<TransitionResult>;
}

/** Claim, cancellation, payment resolution and rescheduling as conditional DynamoDB writes. */
export class DynamoOrderTransitions implements PaymentClaimRepository, ReconciliationWriter {
  constructor(
    private readonly clients: { readonly doc: DynamoDBDocumentClient; readonly docNoRetry: DynamoDBDocumentClient },
    private readonly tables: TransitionTables,
    private readonly settings: TransitionSettings,
    private readonly policy: TxRetryPolicy,
    private readonly execOptions: Pick<ExecuteOptions, 'sleep' | 'random' | 'onRetry'> = {},
  ) {}

  /** Claims the order for payment with one conditional update. */
  claim(order: Order, now: string): Promise<TransitionResult> {
    return this.update(buildClaimInput(this.tables.orders, order, now, this.settings));
  }

  /** Cancels an expired reservation and releases its stock in one transaction. */
  cancelExpired(order: Order, now: string): Promise<TransitionResult> {
    return this.transact(
      'reconcileExpiry',
      order,
      buildExpiryCancellation(this.tables, order, now, this.settings.outboxPendingShards, randomUUID()),
    );
  }

  /** Marks the order PAID, or cancels it and releases its stock, in one transaction. */
  resolvePayment(order: Order, resolution: PaymentResolution, now: string): Promise<TransitionResult> {
    return this.transact(
      'reconcilePayment',
      order,
      buildPaymentResolution(this.tables, order, resolution, now, this.settings.outboxPendingShards, randomUUID()),
    );
  }

  /** Pushes the next check later with one conditional update. */
  reschedule(orderId: string, seenReconcileAt: string, nextAt: string): Promise<TransitionResult> {
    return this.update(buildRescheduleInput(this.tables.orders, orderId, seenReconcileAt, nextAt));
  }

  /** Sends a conditional update, reporting a failed condition as 'conflict'. */
  private async update(input: UpdateCommandInput): Promise<TransitionResult> {
    try {
      await this.clients.doc.send(new UpdateCommand(input));
      return 'applied';
    } catch (err) {
      if (errorName(err) === 'ConditionalCheckFailedException') return 'conflict';
      throw err;
    }
  }

  /**
   * The order update is always action 0: its failed condition means another component moved the
   * order first ('conflict'). Any other failed condition (a release guard) is an invariant breach.
   */
  private async transact(
    operation: 'reconcileExpiry' | 'reconcilePayment',
    order: Order,
    input: TransactWriteCommandInput & { ClientRequestToken: string },
  ): Promise<TransitionResult> {
    const productIds = order.items.map((i) => i.productId);
    try {
      await executeTransaction(this.clients.docNoRetry, input, {
        operation,
        productIds,
        policy: this.policy,
        ...this.execOptions,
      });
      return 'applied';
    } catch (err) {
      if (!(err instanceof TransactionCancelledError)) throw err;
      const codes = err.reasons?.map((r) => r.Code ?? 'None');
      if (codes?.[0] === 'ConditionalCheckFailed') return 'conflict';
      throw new WriteRejectedError(operation, productIds, `transition cancelled: ${codes?.join(',') ?? 'no reasons'}`, {
        cause: err,
      });
    }
  }
}
