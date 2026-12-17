/** Reads orders from the Orders table and converts stored records to the public API shape. */

import { GetCommand, type DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb';
import { OrderRecordSchema, type Order, type OrderRecord } from '#src/types';

/**
 * Order reads. Orders are only ever written with conditional writes: creation in
 * src/repositories/orderCreation.ts, status transitions in src/repositories/saga.ts and
 * src/repositories/orderTransitions.ts.
 */
export interface OrdersRepository {
  /**
   * The order as the API shows it, without reconciliation bookkeeping.
   * `consistent: true` for a strongly consistent read, required when resolving an ambiguous write.
   */
  get(orderId: string, options?: { consistent?: boolean }): Promise<Order | undefined>;
}

/** Strips the internal reconciliation fields (see OrderReconciliationFieldsSchema). */
export function toPublicOrder(record: OrderRecord): Order {
  const { reservationExpiresAt: _a, reconcileShard: _b, reconcileAt: _c, paymentClaimedAt: _d, ...order } = record;
  return order;
}

/** OrdersRepository backed by the Orders table. */
export class DynamoOrdersRepository implements OrdersRepository {
  constructor(
    private readonly clients: { readonly doc: DynamoDBDocumentClient },
    private readonly tableName: string,
  ) {}

  /** Reads the order and strips its reconciliation fields. */
  async get(orderId: string, options: { consistent?: boolean } = {}): Promise<Order | undefined> {
    const record = await this.getRecord(orderId, options);
    return record === undefined ? undefined : toPublicOrder(record);
  }

  /** The stored item, including reconciliation fields. */
  async getRecord(orderId: string, options: { consistent?: boolean } = {}): Promise<OrderRecord | undefined> {
    const out = await this.clients.doc.send(
      new GetCommand({
        TableName: this.tableName,
        Key: { orderId },
        ConsistentRead: options.consistent ?? false,
      }),
    );
    if (out.Item === undefined) return undefined;
    return OrderRecordSchema.parse(out.Item);
  }
}
