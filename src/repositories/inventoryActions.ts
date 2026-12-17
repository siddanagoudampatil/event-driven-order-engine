/**
 * Builds the guarded inventory updates used inside transactions and explains why one of them
 * failed.
 */

import type { ReservationLine } from '#src/domain/orderMath';
import {
  InsufficientStockError,
  MalformedInventoryError,
  ProductNotFoundError,
  WriteRejectedError,
  type WriteOperation,
} from '#src/errors';
import { hasItemImage, readNumberAttribute } from './dynamoErrors';
import { parseInventoryItem } from './inventory';

/**
 * Guarded inventory updates, used only as actions inside a TransactWriteItems.
 *
 * Reserve:  SET reserved = reserved + :q, available = available - :q
 *           IF  attribute_exists(productId) AND available >= :q
 * Release:  SET reserved = reserved - :q, available = available + :q
 *           IF  attribute_exists(productId) AND reserved >= :q
 *
 * Each update adds :q to one counter and subtracts it from the other, so
 * available + reserved = stock is preserved; the guard is evaluated by DynamoDB against the
 * item's current value as part of the same atomic write, so the decremented counter can never go
 * below zero. `stock` is never written here.
 */
export type InventoryOp = 'reserve' | 'release';

const EXPRESSIONS: Record<InventoryOp, { update: string; condition: string }> = {
  reserve: {
    update: 'SET reserved = reserved + :q, available = available - :q, updatedAt = :now',
    condition: 'attribute_exists(productId) AND available >= :q',
  },
  release: {
    update: 'SET reserved = reserved - :q, available = available + :q, updatedAt = :now',
    condition: 'attribute_exists(productId) AND reserved >= :q',
  },
};

/** The TransactWriteItems action that reserves or releases `line.quantity` of one product. */
export function inventoryUpdateAction(table: string, op: InventoryOp, line: ReservationLine, now: string) {
  return {
    Update: {
      TableName: table,
      Key: { productId: line.productId },
      UpdateExpression: EXPRESSIONS[op].update,
      ConditionExpression: EXPRESSIONS[op].condition,
      ExpressionAttributeValues: { ':q': line.quantity, ':now': now },
      // The item as the condition saw it: the authoritative evidence for WHY it failed, unlike a
      // later read that can race other writers.
      ReturnValuesOnConditionCheckFailure: 'ALL_OLD' as const,
    },
  };
}

/**
 * The guard `attribute_exists(productId) AND <counter> >= :q` failed for `line`. Determine which
 * clause failed:
 *
 * 1. Prefer the item image DynamoDB returned with the cancellation reason (ALL_OLD).
 * 2. With no image (the item did not exist, or an emulator omits images), a consistent read
 *    diagnoses by elimination: missing => not found; malformed => malformed; well-formed => the
 *    counter clause is the only one that can have failed. The read's CURRENT counter value is
 *    never used as evidence. This assumes inventory records are not deleted, reseeded, or replaced
 *    while orders are being served.
 */
export async function explainInventoryConditionFailure(
  op: InventoryOp,
  operation: WriteOperation,
  line: ReservationLine,
  image: unknown,
  readRaw: (productId: string) => Promise<Record<string, unknown> | undefined>,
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
        : new WriteRejectedError(operation, [line.productId], `reserved (${value}) < release quantity`, { cause });
    }
    return new WriteRejectedError(operation, [line.productId], 'condition failed but item image satisfies it', {
      cause,
    });
  }

  let current: Record<string, unknown> | undefined;
  try {
    current = await readRaw(line.productId);
  } catch (readErr) {
    return new WriteRejectedError(operation, [line.productId], 'condition failed; diagnostic read failed', {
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
    : new WriteRejectedError(operation, [line.productId], 'reserved < release quantity', { cause });
}
