import { randomUUID } from 'node:crypto';
import {
  BatchGetCommand,
  GetCommand,
  TransactWriteCommand,
  UpdateCommand,
  type DynamoDBDocumentClient,
} from '@aws-sdk/lib-dynamodb';
import { aggregateLines, assertWithinTransactionLimit, type ReservationLine } from '../domain/orderMath';
import {
  AmbiguousWriteError,
  InsufficientStockError,
  InventoryContentionError,
  InventoryLookupIncompleteError,
  MalformedInventoryError,
  ProductNotFoundError,
  WriteRejectedError,
} from '../errors';
import { InventorySchema, type Inventory } from '../types';
import {
  classifyWriteFailure,
  errorName,
  hasItemImage,
  readNumberAttribute,
} from './dynamoErrors';

/**
 * Inventory invariant (every reservation and release preserves it):
 *
 *     available + reserved = stock,   available >= 0,   reserved >= 0
 *
 * Reserve:  SET reserved = reserved + :q, available = available - :q
 *           IF  attribute_exists(productId) AND available >= :q
 * Release:  SET reserved = reserved - :q, available = available + :q
 *           IF  attribute_exists(productId) AND reserved >= :q
 *
 * Each update adds :q to one counter and subtracts it from the other, so the sum is unchanged.
 * The guard is evaluated by DynamoDB against the item's current value as part of the same
 * single-item atomic write, so concurrent requests cannot interleave between check and write.
 * The counter being decremented therefore never goes below zero. `stock` is never written here.
 */
export interface InventoryRepository {
  /** Price in cents per productId. Throws ProductNotFoundError for unknown ids. */
  getPrices(productIds: readonly string[]): Promise<Map<string, number>>;
  reserve(items: readonly ReservationLine[]): Promise<void>;
  release(items: readonly ReservationLine[]): Promise<void>;
}

export interface InventoryRepositoryClients {
  /** Default SDK retries: reads and token-protected transactions. */
  readonly doc: DynamoDBDocumentClient;
  /** maxAttempts: 1, for non-idempotent single-item updates. */
  readonly docNoRetry: DynamoDBDocumentClient;
}

const RESERVE_UPDATE = 'SET reserved = reserved + :q, available = available - :q, updatedAt = :now';
const RESERVE_CONDITION = 'attribute_exists(productId) AND available >= :q';
const RELEASE_UPDATE = 'SET reserved = reserved - :q, available = available + :q, updatedAt = :now';
const RELEASE_CONDITION = 'attribute_exists(productId) AND reserved >= :q';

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

type Operation = 'reserve' | 'release';

export class DynamoInventoryRepository implements InventoryRepository {
  constructor(
    private readonly clients: InventoryRepositoryClients,
    private readonly tableName: string,
    private readonly sleep: (ms: number) => Promise<void> = (ms) =>
      new Promise((resolve) => setTimeout(resolve, ms)),
  ) {}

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

  private async getRawItem(productId: string): Promise<Record<string, unknown> | undefined> {
    const out = await this.clients.doc.send(
      new GetCommand({ TableName: this.tableName, Key: { productId }, ConsistentRead: true }),
    );
    return out.Item;
  }

  async reserve(items: readonly ReservationLine[]): Promise<void> {
    await this.write('reserve', items);
  }

  async release(items: readonly ReservationLine[]): Promise<void> {
    await this.write('release', items);
  }

  private async write(op: Operation, items: readonly ReservationLine[]): Promise<void> {
    const lines = aggregateLines(items);
    if (lines.length === 0) throw new RangeError(`${op} requires at least one item`);
    // Checked before any write so an oversized order never partially reserves.
    assertWithinTransactionLimit(lines);
    const now = new Date().toISOString();
    if (lines.length === 1) {
      const [line] = lines as [ReservationLine];
      await this.writeSingle(op, line, now);
    } else {
      await this.writeTransaction(op, lines, now);
    }
  }

  private updateParams(op: Operation, line: ReservationLine, now: string) {
    return {
      TableName: this.tableName,
      Key: { productId: line.productId },
      UpdateExpression: op === 'reserve' ? RESERVE_UPDATE : RELEASE_UPDATE,
      ConditionExpression: op === 'reserve' ? RESERVE_CONDITION : RELEASE_CONDITION,
      ExpressionAttributeValues: { ':q': line.quantity, ':now': now },
      // Ask DynamoDB for the item as it was when the condition failed: the authoritative
      // evidence for *why* it failed, unlike a later read that can race other writers.
      ReturnValuesOnConditionCheckFailure: 'ALL_OLD' as const,
    };
  }

  /** One UpdateItem on the no-retry client: a timeout is never replayed automatically. */
  private async writeSingle(op: Operation, line: ReservationLine, now: string): Promise<void> {
    try {
      await this.clients.docNoRetry.send(new UpdateCommand(this.updateParams(op, line, now)));
    } catch (err) {
      if (errorName(err) === 'ConditionalCheckFailedException') {
        // Definite: the condition failed, nothing was written.
        const image = (err as { Item?: unknown }).Item;
        throw await this.explainConditionFailure(op, line, image, err);
      }
      throw this.nonConditionalFailure(op, [line], err);
    }
  }

  /**
   * One TransactWriteItems with one update per distinct product: all or nothing. The explicit
   * ClientRequestToken is part of the command input, so SDK retries of this call reuse it and
   * DynamoDB treats a replay of an already-committed transaction as a no-op success.
   */
  private async writeTransaction(
    op: Operation,
    lines: readonly ReservationLine[],
    now: string,
  ): Promise<void> {
    try {
      await this.clients.doc.send(
        new TransactWriteCommand({
          ClientRequestToken: randomUUID(),
          TransactItems: lines.map((line) => ({ Update: this.updateParams(op, line, now) })),
        }),
      );
    } catch (err) {
      if (errorName(err) === 'TransactionCanceledException') {
        // Definite: a cancelled transaction applies none of its writes.
        throw await this.explainCancellation(op, lines, err);
      }
      throw this.nonConditionalFailure(op, lines, err);
    }
  }

  private nonConditionalFailure(op: Operation, lines: readonly ReservationLine[], err: unknown): Error {
    const ids = lines.map((l) => l.productId);
    switch (classifyWriteFailure(err)) {
      case 'contention':
        return new InventoryContentionError(ids, errorName(err) ?? 'throttled', { cause: err });
      case 'rejected':
        return new WriteRejectedError(op, ids, errorName(err) ?? 'rejected', { cause: err });
      case 'ambiguous':
        return new AmbiguousWriteError(op, ids, { cause: err });
    }
  }

  /**
   * Uses each item's cancellation reason. Only a `ConditionalCheckFailed` reason can produce
   * InsufficientStock; a TransactionConflict or an unexplained cancellation never does, even if a
   * follow-up read would show low stock (that read reflects a later state, not the failure).
   */
  private async explainCancellation(
    op: Operation,
    lines: readonly ReservationLine[],
    err: unknown,
  ): Promise<Error> {
    const ids = lines.map((l) => l.productId);
    const reasons = (err as { CancellationReasons?: Array<{ Code?: string; Item?: unknown }> })
      .CancellationReasons;
    if (!Array.isArray(reasons) || reasons.length !== lines.length) {
      return new WriteRejectedError(op, ids, 'transaction cancelled without per-item reasons', {
        cause: err,
      });
    }
    const failedIdx = reasons.findIndex((r) => r.Code === 'ConditionalCheckFailed');
    const failedLine = lines[failedIdx];
    if (failedLine !== undefined) {
      return this.explainConditionFailure(op, failedLine, reasons[failedIdx]?.Item, err);
    }
    const codes = reasons.map((r) => r.Code ?? 'None');
    if (codes.some((c) => c === 'TransactionConflict' || c === 'ThrottlingError' || c === 'ProvisionedThroughputExceeded')) {
      return new InventoryContentionError(ids, `transaction cancelled: ${codes.join(',')}`, { cause: err });
    }
    return new WriteRejectedError(op, ids, `transaction cancelled: ${codes.join(',')}`, { cause: err });
  }

  /**
   * The guard `attribute_exists(productId) AND <counter> >= :q` failed for `line`. Determine which
   * clause failed:
   *
   * 1. Prefer the item image DynamoDB returned with the failure (ALL_OLD). It is the item as the
   *    condition saw it.
   * 2. With no image (the item did not exist, or an emulator does not return images), fall back to
   *    a consistent read for diagnosis by elimination: a missing item => not found; a malformed
   *    item => malformed; a well-formed item => the counter clause is the only one that can have
   *    failed. The read's *current* counter value is never used as evidence. Elimination assumes
   *    items are not deleted or rewritten while serving traffic (the seed runs beforehand).
   */
  private async explainConditionFailure(
    op: Operation,
    line: ReservationLine,
    image: unknown,
    cause: unknown,
  ): Promise<Error> {
    const counter = op === 'reserve' ? 'available' : 'reserved';
    if (hasItemImage(image)) {
      const value = readNumberAttribute(image, counter);
      if (value === undefined) {
        return new MalformedInventoryError(line.productId, `\`${counter}\` missing or not an integer`);
      }
      if (value < line.quantity) {
        return op === 'reserve'
          ? new InsufficientStockError(line.productId, line.quantity, 'condition-image', value)
          : new WriteRejectedError(op, [line.productId], `reserved (${value}) < release quantity`, { cause });
      }
      return new WriteRejectedError(op, [line.productId], 'condition failed but item image satisfies it', {
        cause,
      });
    }

    let current: Record<string, unknown> | undefined;
    try {
      current = await this.getRawItem(line.productId);
    } catch (readErr) {
      return new WriteRejectedError(op, [line.productId], 'condition failed; diagnostic read failed', {
        cause: readErr,
      });
    }
    if (current === undefined) return new ProductNotFoundError([line.productId]);
    try {
      parseInventoryItem(current);
    } catch (parseErr) {
      return parseErr instanceof Error ? parseErr : new MalformedInventoryError(line.productId, 'unparseable');
    }
    return op === 'reserve'
      ? new InsufficientStockError(line.productId, line.quantity, 'elimination')
      : new WriteRejectedError(op, [line.productId], 'reserved < release quantity', { cause });
  }
}
