import { GetCommand, type DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb';
import { OrderSchema, type Order } from '#src/types';

/**
 * Order reads. Orders are only ever written inside transactions: creation in
 * src/repositories/orderCreation.ts, status transitions in the payment saga.
 */
export interface OrdersRepository {
  /** `consistent: true` for a strongly consistent read, required when resolving an ambiguous write. */
  get(orderId: string, options?: { consistent?: boolean }): Promise<Order | undefined>;
}

export class DynamoOrdersRepository implements OrdersRepository {
  constructor(
    private readonly clients: { readonly doc: DynamoDBDocumentClient },
    private readonly tableName: string,
  ) {}

  async get(orderId: string, options: { consistent?: boolean } = {}): Promise<Order | undefined> {
    const out = await this.clients.doc.send(
      new GetCommand({
        TableName: this.tableName,
        Key: { orderId },
        ConsistentRead: options.consistent ?? false,
      }),
    );
    if (out.Item === undefined) return undefined;
    return OrderSchema.parse(out.Item);
  }
}
