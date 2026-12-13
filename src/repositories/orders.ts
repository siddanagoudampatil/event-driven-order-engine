import { GetCommand, PutCommand, type DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb';
import { AmbiguousWriteError, DomainError, WriteRejectedError } from '../errors';
import { OrderSchema, type Order } from '../types';
import { classifyWriteFailure, errorName } from './dynamoErrors';

/** `attribute_not_exists(orderId)` failed: THIS request wrote nothing, but an item with that id exists. */
export class OrderAlreadyExistsError extends DomainError {
  readonly code = 'ORDER_ALREADY_EXISTS';
  constructor(
    readonly orderId: string,
    options?: { cause?: unknown },
  ) {
    super(`Order ${orderId} already exists`, options);
  }
}

export interface OrdersRepository {
  /**
   * Throws:
   * - WriteRejectedError: definitely not committed (validation, throttling, missing table, ...).
   * - OrderAlreadyExistsError: definitely not committed by this request; an item with the id exists.
   * - AmbiguousWriteError: outcome unknown (timeout, connection reset, 5xx, unknown error).
   */
  create(order: Order): Promise<void>;
  /** `consistent: true` for a strongly consistent read, required when resolving an ambiguous write. */
  get(orderId: string, options?: { consistent?: boolean }): Promise<Order | undefined>;
}

export interface OrdersRepositoryClients {
  readonly doc: DynamoDBDocumentClient;
  /** maxAttempts: 1. A timed-out PutItem is never replayed by the SDK. */
  readonly docNoRetry: DynamoDBDocumentClient;
}

export class DynamoOrdersRepository implements OrdersRepository {
  constructor(
    private readonly clients: OrdersRepositoryClients,
    private readonly tableName: string,
  ) {}

  async create(order: Order): Promise<void> {
    try {
      await this.clients.docNoRetry.send(
        new PutCommand({
          TableName: this.tableName,
          Item: order,
          ConditionExpression: 'attribute_not_exists(orderId)',
        }),
      );
    } catch (err) {
      const ids = order.items.map((i) => i.productId);
      if (errorName(err) === 'ConditionalCheckFailedException') {
        throw new OrderAlreadyExistsError(order.orderId, { cause: err });
      }
      const kind = classifyWriteFailure(err);
      if (kind === 'ambiguous') throw new AmbiguousWriteError('createOrder', ids, { cause: err });
      throw new WriteRejectedError('createOrder', ids, errorName(err) ?? kind, { cause: err });
    }
  }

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
