import { createHash } from 'node:crypto';
import {
  ORDER_EVENT_SCHEMA_VERSION,
  OrderEventEnvelopeSchema,
  type Order,
  type OrderEventEnvelope,
  type OutboxRecord,
} from '#src/types';

/** Stable shard for an event: spreads pending outbox records over `shards` GSI partitions. */
export function pendingShardFor(eventId: string, shards: number): string {
  const n = parseInt(createHash('sha256').update(eventId).digest('hex').slice(0, 8), 16) % shards;
  return `P#${n}`;
}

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
