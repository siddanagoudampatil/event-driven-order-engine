import { randomUUID } from 'node:crypto';
import {
  GetCommand,
  type DynamoDBDocumentClient,
  type TransactWriteCommandInput,
} from '@aws-sdk/lib-dynamodb';
import { z } from 'zod';
import type { TxRetryPolicy } from '../config';
import { WriteRejectedError } from '../errors';
import type { Order } from '../types';
import { inventoryUpdateAction } from './inventoryActions';
import { executeTransaction, TransactionCancelledError, type ExecuteOptions } from './transactions';

export const ProcessedEventSchema = z
  .object({
    eventId: z.string().uuid(),
    eventType: z.string(),
    orderId: z.string().uuid(),
    outcome: z.enum(['PAID', 'CANCELLED']),
    processedAt: z.string().datetime(),
  })
  .strict();
export type ProcessedEvent = z.infer<typeof ProcessedEventSchema>;

export interface SagaTables {
  readonly inventory: string;
  readonly orders: string;
  readonly processedEvents: string;
}

export type SagaDecision =
  | { readonly outcome: 'PAID'; readonly paymentReference: string }
  | { readonly outcome: 'CANCELLED'; readonly cancelReason: string };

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

/** The order is no longer INVENTORY_RESERVED. Nothing was written. */
export class OrderStateConflictError extends Error {
  override readonly name = 'OrderStateConflictError';
}

/**
 * The payment step as ONE TransactWriteItems:
 *
 * Approved:  Put ProcessedEvents(eventId)        IF attribute_not_exists(eventId)
 *            Update order -> PAID, paidAt, paymentReference
 *                                               IF status = INVENTORY_RESERVED
 * Declined:  Put ProcessedEvents(eventId)        IF attribute_not_exists(eventId)
 *            Update order -> CANCELLED, cancelReason, cancelledAt
 *                                               IF status = INVENTORY_RESERVED
 *            per line: reserved -= q, available += q
 *                                               IF attribute_exists(productId) AND reserved >= q
 *
 * Stock can be released at most once: the release commits only together with the status change
 * away from INVENTORY_RESERVED and with the ProcessedEvents record, and both conditions fail on any
 * later attempt. 1 + 1 + 97 lines = 99 actions, within the 100-action limit.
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
    items.push({
      Update: {
        TableName: tables.orders,
        Key: { orderId: order.orderId },
        UpdateExpression: 'SET #s = :paid, paidAt = :now, paymentReference = :ref, updatedAt = :now',
        ConditionExpression: '#s = :reserved',
        ExpressionAttributeNames: { '#s': 'status' },
        ExpressionAttributeValues: {
          ':paid': 'PAID',
          ':reserved': 'INVENTORY_RESERVED',
          ':now': now,
          ':ref': decision.paymentReference,
        },
      },
    });
  } else {
    items.push({
      Update: {
        TableName: tables.orders,
        Key: { orderId: order.orderId },
        UpdateExpression: 'SET #s = :cancelled, cancelledAt = :now, cancelReason = :reason, updatedAt = :now',
        ConditionExpression: '#s = :reserved',
        ExpressionAttributeNames: { '#s': 'status' },
        ExpressionAttributeValues: {
          ':cancelled': 'CANCELLED',
          ':reserved': 'INVENTORY_RESERVED',
          ':now': now,
          ':reason': decision.cancelReason,
        },
      },
    });
    for (const item of order.items) {
      items.push(
        inventoryUpdateAction(tables.inventory, 'release', { productId: item.productId, quantity: item.quantity }, now),
      );
    }
  }
  return { ClientRequestToken: clientRequestToken, TransactItems: items };
}

export interface SagaRepository {
  getProcessed(eventId: string): Promise<ProcessedEvent | undefined>;
  /**
   * Commits the step or throws: EventAlreadyProcessedError, OrderStateConflictError,
   * WriteRejectedError (e.g. a release guard failed: an invariant breach), InventoryContentionError
   * (retry budget exhausted), AmbiguousWriteError (outcome unknown).
   */
  apply(step: SagaStep): Promise<void>;
}

export class DynamoSagaRepository implements SagaRepository {
  constructor(
    private readonly clients: { readonly doc: DynamoDBDocumentClient; readonly docNoRetry: DynamoDBDocumentClient },
    private readonly tables: SagaTables,
    private readonly policy: TxRetryPolicy,
    private readonly execOptions: Pick<ExecuteOptions, 'sleep' | 'random' | 'onRetry'> = {},
  ) {}

  async getProcessed(eventId: string): Promise<ProcessedEvent | undefined> {
    const out = await this.clients.doc.send(
      new GetCommand({ TableName: this.tables.processedEvents, Key: { eventId }, ConsistentRead: true }),
    );
    return out.Item === undefined ? undefined : ProcessedEventSchema.parse(out.Item);
  }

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
        throw new OrderStateConflictError(`order ${step.order.orderId} is not INVENTORY_RESERVED`, { cause: err });
      }
      const failedLine = codes?.findIndex((c, i) => i >= 2 && c === 'ConditionalCheckFailed') ?? -1;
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
