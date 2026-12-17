/**
 * Builds outbox events and the deterministic shard keys and event ids that the relay and
 * reconciler depend on.
 */

import { createHash } from 'node:crypto';
import {
  ORDER_EVENT_SCHEMA_VERSION,
  OrderEventEnvelopeSchema,
  type Order,
  type OrderEventEnvelope,
  type OutboxRecord,
} from '#src/types';

/** Stable shard for an order in the ReconcileByDeadline index: `R#0` .. `R#<shards-1>`. */
export function reconcileShardFor(orderId: string, shards: number): string {
  const n = parseInt(createHash('sha256').update(orderId).digest('hex').slice(0, 8), 16) % shards;
  return `R#${n}`;
}

/** Every ReconcileByDeadline shard key, `R#0` .. `R#<shards-1>`. */
export function allReconcileShards(shards: number): string[] {
  return Array.from({ length: shards }, (_, i) => `R#${i}`);
}

/**
 * The eventId of an order's ORDER_CANCELLED event. An order is cancelled at most once, so the id is
 * derived from the orderId (a UUIDv8 from SHA-256): every attempt, retry or competing component
 * writes the same outbox key, guarded by attribute_not_exists(eventId).
 */
export function cancellationEventId(orderId: string): string {
  const h = createHash('sha256').update(`ORDER_CANCELLED:${orderId}`).digest('hex');
  const variant = ((parseInt(h.charAt(16), 16) & 0x3) | 0x8).toString(16);
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-8${h.slice(13, 16)}-${variant}${h.slice(17, 20)}-${h.slice(20, 32)}`;
}

/** The ORDER_CANCELLED outbox record written in the transaction that cancels the order. */
export function orderCancelledOutboxRecord(
  order: Pick<Order, 'orderId' | 'customerId' | 'items'>,
  cancelReason: string,
  cancelledAt: string,
  shards: number,
): OutboxRecord {
  const eventId = cancellationEventId(order.orderId);
  return {
    eventId,
    eventType: 'ORDER_CANCELLED',
    orderId: order.orderId,
    occurredAt: cancelledAt,
    schemaVersion: ORDER_EVENT_SCHEMA_VERSION,
    payload: {
      orderId: order.orderId,
      customerId: order.customerId,
      cancelReason,
      cancelledAt,
      releasedItems: order.items.map((i) => ({ productId: i.productId, quantity: i.quantity })),
    },
    pendingShard: pendingShardFor(eventId, shards),
  };
}

/** Stable shard for an event: spreads pending outbox records over `shards` GSI partitions. */
export function pendingShardFor(eventId: string, shards: number): string {
  const n = parseInt(createHash('sha256').update(eventId).digest('hex').slice(0, 8), 16) % shards;
  return `P#${n}`;
}

/** Every PendingByShard shard key, `P#0` .. `P#<shards-1>`. */
export function allPendingShards(shards: number): string[] {
  return Array.from({ length: shards }, (_, i) => `P#${i}`);
}

/** The outbox record written in the same transaction as the order. */
export function orderCreatedOutboxRecord(order: Order, eventId: string, shards: number): OutboxRecord {
  return {
    eventId,
    eventType: 'ORDER_CREATED',
    orderId: order.orderId,
    occurredAt: order.createdAt,
    schemaVersion: ORDER_EVENT_SCHEMA_VERSION,
    payload: {
      orderId: order.orderId,
      customerId: order.customerId,
      totalAmountCents: order.totalAmountCents,
      items: order.items,
    },
    pendingShard: pendingShardFor(eventId, shards),
  };
}

/** The SQS message body: the outbox record without its relay bookkeeping. */
export function toEnvelope(record: OutboxRecord): OrderEventEnvelope {
  const { pendingShard: _p, publishedAt: _q, ...envelope } = record;
  return OrderEventEnvelopeSchema.parse(envelope);
}
