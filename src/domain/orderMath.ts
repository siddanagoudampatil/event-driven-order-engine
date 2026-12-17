/**
 * Pure order arithmetic: merging duplicate lines, enforcing the transaction size limit and pricing
 * in integer cents.
 */

import { AmountOverflowError, TooManyItemsError } from '#src/errors';
import { MAX_DISTINCT_PRODUCTS_PER_ORDER, type OrderItem } from '#src/types';

/** One product and the total quantity to reserve or release for it. */
export interface ReservationLine {
  readonly productId: string;
  readonly quantity: number;
}

/**
 * Merges duplicate productIds (summing quantities), preserving first-seen order. Every reservation
 * must go through this: two separate updates for the same product inside one transaction are
 * rejected by DynamoDB, and two separate UpdateItems would not be atomic.
 */
export function aggregateLines(
  items: ReadonlyArray<{ readonly productId: string; readonly quantity: number }>,
): ReservationLine[] {
  const totals = new Map<string, number>();
  for (const { productId, quantity } of items) {
    if (!Number.isSafeInteger(quantity) || quantity <= 0) {
      throw new RangeError(`Quantity for ${productId} must be a positive safe integer`);
    }
    const sum = (totals.get(productId) ?? 0) + quantity;
    if (!Number.isSafeInteger(sum)) throw new AmountOverflowError('quantity');
    totals.set(productId, sum);
  }
  return [...totals].map(([productId, quantity]) => ({ productId, quantity }));
}

/** Throws TooManyItemsError when the order has more distinct products than one transaction can reserve. */
export function assertWithinTransactionLimit(
  lines: readonly ReservationLine[],
  limit = MAX_DISTINCT_PRODUCTS_PER_ORDER,
): void {
  if (lines.length > limit) throw new TooManyItemsError(lines.length, limit);
}

/** Multiplies and sums in integer cents, failing instead of silently losing precision. */
export function priceLines(
  lines: readonly ReservationLine[],
  pricesCents: ReadonlyMap<string, number>,
): { items: OrderItem[]; totalAmountCents: number } {
  let total = 0;
  const items = lines.map(({ productId, quantity }) => {
    const unitPriceCents = pricesCents.get(productId);
    if (unitPriceCents === undefined) throw new Error(`Missing price for ${productId}`);
    const lineTotal = unitPriceCents * quantity;
    if (!Number.isSafeInteger(lineTotal)) throw new AmountOverflowError('total');
    total += lineTotal;
    if (!Number.isSafeInteger(total)) throw new AmountOverflowError('total');
    return { productId, quantity, unitPriceCents };
  });
  return { items, totalAmountCents: total };
}
