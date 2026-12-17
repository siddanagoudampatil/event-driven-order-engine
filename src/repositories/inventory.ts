/** Reads products and prices from the Inventory table. */

import { BatchGetCommand, GetCommand, type DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb';
import { InventoryLookupIncompleteError, MalformedInventoryError, ProductNotFoundError } from '#src/errors';
import { InventorySchema, type Inventory } from '#src/types';

/**
 * Inventory reads. Every inventory WRITE is a guarded update inside a transaction: reservations
 * in order creation (src/repositories/orderCreation.ts) and releases in the payment saga, both
 * built by src/repositories/inventoryActions.ts so they share one representation:
 *
 *     available + reserved = stock,   available >= 0,   reserved >= 0
 */
export interface InventoryRepository {
  /** Price in cents per productId. Throws ProductNotFoundError for unknown ids. */
  getPrices(productIds: readonly string[]): Promise<Map<string, number>>;
  /** Raw strongly consistent read, for diagnosing a failed condition. */
  getRawItem(productId: string): Promise<Record<string, unknown> | undefined>;
}

/** The DynamoDB client the inventory reads use. */
export interface InventoryRepositoryClients {
  /** Default SDK retries: reads only. */
  readonly doc: DynamoDBDocumentClient;
}

const BATCH_GET_LIMIT = 100;
const BATCH_GET_MAX_ATTEMPTS = 5;

/** Parses a stored item; fails explicitly on the legacy representation without `available`. */
export function parseInventoryItem(raw: Record<string, unknown>): Inventory {
  const productId = typeof raw['productId'] === 'string' ? raw['productId'] : '<unknown>';
  if (!('available' in raw)) {
    throw new MalformedInventoryError(
      productId,
      'missing `available` attribute (legacy representation). Restart LocalStack and run `npm run seed`.',
    );
  }
  const parsed = InventorySchema.safeParse(raw);
  if (!parsed.success) {
    throw new MalformedInventoryError(productId, parsed.error.issues.map((i) => i.message).join('; '));
  }
  return parsed.data;
}


/** InventoryRepository backed by the Inventory table, with bounded retries for BatchGet. */
export class DynamoInventoryRepository implements InventoryRepository {
  constructor(
    private readonly clients: InventoryRepositoryClients,
    private readonly tableName: string,
    private readonly sleep: (ms: number) => Promise<void> = (ms) =>
      new Promise((resolve) => setTimeout(resolve, ms)),
  ) {}

  /** Looks up prices in chunks of 100 keys and throws ProductNotFoundError for any id that does not exist. */
  async getPrices(productIds: readonly string[]): Promise<Map<string, number>> {
    const unique = [...new Set(productIds)];
    const prices = new Map<string, number>();
    for (let i = 0; i < unique.length; i += BATCH_GET_LIMIT) {
      const chunk = unique.slice(i, i + BATCH_GET_LIMIT);
      for (const item of await this.batchGetAll(chunk)) {
        const inv = parseInventoryItem(item);
        prices.set(inv.productId, inv.priceCents);
      }
    }
    // Only reached after every key was processed, so absence really means "no such item".
    const missing = unique.filter((id) => !prices.has(id));
    if (missing.length > 0) throw new ProductNotFoundError(missing);
    return prices;
  }

  /** BatchGet with bounded retries of UnprocessedKeys. Errors propagate as DynamoDB failures. */
  private async batchGetAll(productIds: readonly string[]): Promise<Record<string, unknown>[]> {
    const found: Record<string, unknown>[] = [];
    let pending: Record<string, unknown>[] = productIds.map((productId) => ({ productId }));
    for (let attempt = 1; pending.length > 0; attempt++) {
      if (attempt > BATCH_GET_MAX_ATTEMPTS) {
        const ids = pending.map((k) => String(k['productId']));
        throw new InventoryLookupIncompleteError(ids);
      }
      if (attempt > 1) await this.sleep(25 * 2 ** (attempt - 2));
      const out = await this.clients.doc.send(
        new BatchGetCommand({ RequestItems: { [this.tableName]: { Keys: pending } } }),
      );
      found.push(...(out.Responses?.[this.tableName] ?? []));
      pending = out.UnprocessedKeys?.[this.tableName]?.Keys ?? [];
    }
    return found;
  }

  /** Strongly consistent read of one item (diagnosis, tests). Undefined if absent. */
  async getItem(productId: string): Promise<Inventory | undefined> {
    const raw = await this.getRawItem(productId);
    return raw === undefined ? undefined : parseInventoryItem(raw);
  }

  /** Raw strongly consistent read (no parsing), used to diagnose failed conditions. */
  async getRawItem(productId: string): Promise<Record<string, unknown> | undefined> {
    const out = await this.clients.doc.send(
      new GetCommand({ TableName: this.tableName, Key: { productId }, ConsistentRead: true }),
    );
    return out.Item;
  }
}
