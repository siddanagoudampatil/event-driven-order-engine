/**
 * Idempotency-Key support: key format, hashing of keys and request bodies, and reads of stored key
 * records.
 */

import { createHash } from 'node:crypto';
import { GetCommand, type DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb';
import { aggregateLines } from '#src/domain/orderMath';
import { IdempotencyRecordSchema, type CreateOrderInput, type IdempotencyRecord } from '#src/types';

/**
 * Idempotency-Key header format: 8-128 characters from [A-Za-z0-9._:-]. Fits UUIDs, ULIDs and
 * prefixed client ids ("checkout:7f3a..."). Keys are global (no per-customer scoping, since the
 * API has no authentication yet); clients should use random keys such as UUIDv4.
 */
export const IDEMPOTENCY_KEY_PATTERN = /^[A-Za-z0-9._:-]{8,128}$/;

/** Hex SHA-256 of a UTF-8 string. */
const sha256 = (s: string) => createHash('sha256').update(s, 'utf8').digest('hex');

/** The stored and logged identity of a key. The raw key is never persisted or logged. */
export function hashIdempotencyKey(key: string): string {
  return sha256(key);
}

/**
 * SHA-256 of the canonical form of the VALIDATED client input: repeated productIds aggregated and
 * lines sorted by productId, serialized as a fixed-shape array. Equivalent orderings and splits of
 * the same items hash equally; server-generated fields (ids, prices, timestamps) are excluded.
 */
export function canonicalRequestHash(input: CreateOrderInput): string {
  const lines = aggregateLines(input.items)
    .slice()
    .sort((a, b) => (a.productId < b.productId ? -1 : a.productId > b.productId ? 1 : 0))
    .map((l) => [l.productId, l.quantity]);
  return sha256(JSON.stringify(['v1', input.customerId, lines]));
}

/** A key is active until its logical deadline, regardless of whether TTL has deleted it yet. */
export function isActive(record: IdempotencyRecord, nowEpochSeconds: number): boolean {
  return record.expiresAtEpochSeconds > nowEpochSeconds;
}

/** Read access to stored idempotency records, keyed by the hash of the client's key. */
export interface IdempotencyRepository {
  /** The record for `keyHash`, or undefined if none is stored. */
  get(keyHash: string): Promise<IdempotencyRecord | undefined>;
}

/** IdempotencyRepository backed by the IdempotencyKeys table. */
export class DynamoIdempotencyRepository implements IdempotencyRepository {
  constructor(
    private readonly clients: { readonly doc: DynamoDBDocumentClient },
    private readonly tableName: string,
  ) {}

  /** Always strongly consistent: it decides replay vs 422 vs claim. */
  async get(keyHash: string): Promise<IdempotencyRecord | undefined> {
    const out = await this.clients.doc.send(
      new GetCommand({ TableName: this.tableName, Key: { keyHash }, ConsistentRead: true }),
    );
    return out.Item === undefined ? undefined : IdempotencyRecordSchema.parse(out.Item);
  }
}
