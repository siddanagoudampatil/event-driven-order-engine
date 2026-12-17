/**
 * Commits the payment step's outcome (PAID or CANCELLED) together with event deduplication in one
 * transaction.
 */

import { randomUUID } from 'node:crypto';
import {
  GetCommand,
  type DynamoDBDocumentClient,
  type TransactWriteCommandInput,
} from '@aws-sdk/lib-dynamodb';
import { z } from 'zod';
import type { TxRetryPolicy } from '#src/config';
import { WriteRejectedError } from '#src/errors';
import type { Order } from '#src/types';
import { cancellationActions, paidAction } from './orderTransitions';
import { executeTransaction, TransactionCancelledError, type ExecuteOptions } from './transactions';

/** A delivered event the payment worker has already handled, and what it decided. */
export const ProcessedEventSchema = z.strictObject({
  eventId: z.uuid(),
  eventType: z.string(),
  orderId: z.uuid(),
  outcome: z.enum(['PAID', 'CANCELLED']),
  processedAt: z.iso.datetime(),
});
export type ProcessedEvent = z.infer<typeof ProcessedEventSchema>;

/** Table names (and outbox shard count) the saga transaction writes to. */
export interface SagaTables {
  readonly inventory: string;
  readonly orders: string;
  readonly processedEvents: string;
  readonly outbox: string;
  /** For the ORDER_CANCELLED outbox record a decline writes. */
  readonly outboxPendingShards: number;
}

/** The payment step's decision: paid with the provider's reference, or cancelled with a reason. */
export type SagaDecision =
  | { readonly outcome: 'PAID'; readonly paymentReference: string }
  | { readonly outcome: 'CANCELLED'; readonly cancelReason: string };

/** Everything one saga commit needs: the order, the event being handled, the decision and the time. */
export interface SagaStep {
  readonly order: Order;
  readonly eventId: string;
  readonly eventType: string;
  readonly decision: SagaDecision;
  readonly now: string;
}

/** The event is already recorded in ProcessedEvents: a duplicate delivery. Nothing was written. */
export class EventAlreadyProcessedError extends Error {
  override readonly name = 'EventAlreadyProcessedError';
}

/** The order is no longer PAYMENT_PENDING. Nothing was written. */
export class OrderStateConflictError extends Error {
  override readonly name = 'OrderStateConflictError';
}

/**
 * The payment step's outcome as ONE TransactWriteItems. The worker has already claimed the order
 * (INVENTORY_RESERVED -> PAYMENT_PENDING) before calling the provider.
 *
 * Approved:  Put ProcessedEvents(eventId)        IF attribute_not_exists(eventId)
 *            Update order -> PAID, paidAt, paymentReference
 *                                               IF status = PAYMENT_PENDING
 * Declined:  Put ProcessedEvents(eventId)        IF attribute_not_exists(eventId)
 *            Update order -> CANCELLED, cancelReason, cancelledAt
 *                                               IF status = PAYMENT_PENDING
 *            per line: reserved -= q, available += q
 *                                               IF attribute_exists(productId) AND reserved >= q
 *            Put Outbox ORDER_CANCELLED          IF attribute_not_exists(eventId)
 *
 * Stock can be released at most once: the release commits only together with the status change
 * away from PAYMENT_PENDING (which the reconciler's writes also condition on) and with the
 * ProcessedEvents record. 1 + 1 + 97 lines + 1 = 100 actions, exactly the transaction limit.
 * Both moves also remove the order from the ReconcileByDeadline index.
 */
export function buildSagaTransaction(
  tables: SagaTables,
  step: SagaStep,
  clientRequestToken: string,
): TransactWriteCommandInput & { ClientRequestToken: string } {
  const { order, decision, now } = step;
  const processed: ProcessedEvent = {
    eventId: step.eventId,
    eventType: step.eventType,
    orderId: order.orderId,
    outcome: decision.outcome,
    processedAt: now,
  };
  const items: NonNullable<TransactWriteCommandInput['TransactItems']> = [
    {
      Put: {
        TableName: tables.processedEvents,
        Item: processed,
        ConditionExpression: 'attribute_not_exists(eventId)',
      },
    },
  ];
  if (decision.outcome === 'PAID') {
    items.push(paidAction(tables.orders, order.orderId, decision.paymentReference, now));
  } else {
    items.push(
      ...cancellationActions(tables, order, 'PAYMENT_PENDING', decision.cancelReason, now, tables.outboxPendingShards),
    );
  }
  return { ClientRequestToken: clientRequestToken, TransactItems: items };
}

/** Persistence for the payment step: duplicate checks and the atomic outcome write. */
export interface SagaRepository {
  /** The ProcessedEvents record for `eventId`, if this event was already handled. */
  getProcessed(eventId: string): Promise<ProcessedEvent | undefined>;
  /**
   * Commits the step or throws: EventAlreadyProcessedError, OrderStateConflictError,
   * WriteRejectedError (e.g. a release guard failed: an invariant breach), InventoryContentionError
   * (retry budget exhausted), AmbiguousWriteError (outcome unknown).
   */
  apply(step: SagaStep): Promise<void>;
}

/** SagaRepository backed by DynamoDB transactions. */
export class DynamoSagaRepository implements SagaRepository {
  constructor(
    private readonly clients: { readonly doc: DynamoDBDocumentClient; readonly docNoRetry: DynamoDBDocumentClient },
    private readonly tables: SagaTables,
    private readonly policy: TxRetryPolicy,
    private readonly execOptions: Pick<ExecuteOptions, 'sleep' | 'random' | 'onRetry'> = {},
  ) {}

  /** Strongly consistent read of the ProcessedEvents record. */
  async getProcessed(eventId: string): Promise<ProcessedEvent | undefined> {
    const out = await this.clients.doc.send(
      new GetCommand({ TableName: this.tables.processedEvents, Key: { eventId }, ConsistentRead: true }),
    );
    return out.Item === undefined ? undefined : ProcessedEventSchema.parse(out.Item);
  }

  /**
   * Runs the saga transaction and maps a cancellation to its cause by action index: ProcessedEvents
   * first, then the order's status condition, then the stock releases.
   */
  async apply(step: SagaStep): Promise<void> {
    const input = buildSagaTransaction(this.tables, step, randomUUID());
    const productIds = step.order.items.map((i) => i.productId);
    try {
      await executeTransaction(this.clients.docNoRetry, input, {
        operation: 'sagaPayment',
        productIds,
        policy: this.policy,
        ...this.execOptions,
      });
    } catch (err) {
      if (!(err instanceof TransactionCancelledError)) throw err;
      const codes = err.reasons?.map((r) => r.Code ?? 'None');
      if (codes?.[0] === 'ConditionalCheckFailed') throw new EventAlreadyProcessedError(step.eventId, { cause: err });
      if (codes?.[1] === 'ConditionalCheckFailed') {
        throw new OrderStateConflictError(`order ${step.order.orderId} is not PAYMENT_PENDING`, { cause: err });
      }
      const failedLine = codes?.findIndex((c, i) => i >= 2 && i < 2 + productIds.length && c === 'ConditionalCheckFailed') ?? -1;
      throw new WriteRejectedError(
        'sagaPayment',
        productIds,
        failedLine >= 0
          ? `release guard failed for ${productIds[failedLine - 2]} (reserved < quantity): invariant breach`
          : `saga transaction cancelled: ${codes?.join(',') ?? 'no reasons'}`,
        { cause: err },
      );
    }
  }
}
