/** Unit tests for line aggregation, the per-order product limit and integer-cent pricing. */

import { describe, expect, it } from 'vitest';
import { aggregateLines, assertWithinTransactionLimit, priceLines } from '#src/domain/orderMath';
import { AmountOverflowError, TooManyItemsError } from '#src/errors';

describe('aggregateLines', () => {
  it('merges duplicate productIds and preserves first-seen order', () => {
    expect(
      aggregateLines([
        { productId: 'B', quantity: 1 },
        { productId: 'A', quantity: 2 },
        { productId: 'B', quantity: 3 },
      ]),
    ).toEqual([
      { productId: 'B', quantity: 4 },
      { productId: 'A', quantity: 2 },
    ]);
  });

  it('fails instead of losing precision when summed quantities overflow', () => {
    expect(() =>
      aggregateLines([
        { productId: 'A', quantity: Number.MAX_SAFE_INTEGER },
        { productId: 'A', quantity: 1 },
      ]),
    ).toThrow(AmountOverflowError);
  });
});

describe('assertWithinTransactionLimit', () => {
  // Milestone 2: 97 = 100 transaction actions - order Put - outbox Put - idempotency Put.
  it('allows 97 distinct products and rejects 98', () => {
    /** `n` distinct products, one unit each. */
    const lines = (n: number) => Array.from({ length: n }, (_, i) => ({ productId: `P${i}`, quantity: 1 }));
    expect(() => assertWithinTransactionLimit(lines(97))).not.toThrow();
    expect(() => assertWithinTransactionLimit(lines(98))).toThrow(TooManyItemsError);
  });
});

describe('priceLines', () => {
  it('computes integer-cent totals from server-side prices', () => {
    const prices = new Map([
      ['A', 1999],
      ['B', 250],
    ]);
    expect(
      priceLines(
        [
          { productId: 'A', quantity: 3 },
          { productId: 'B', quantity: 2 },
        ],
        prices,
      ),
    ).toEqual({
      items: [
        { productId: 'A', quantity: 3, unitPriceCents: 1999 },
        { productId: 'B', quantity: 2, unitPriceCents: 250 },
      ],
      totalAmountCents: 3 * 1999 + 2 * 250,
    });
  });

  it('rejects a line total or order total beyond MAX_SAFE_INTEGER', () => {
    const big = Math.floor(Number.MAX_SAFE_INTEGER / 2);
    expect(() => priceLines([{ productId: 'A', quantity: 3 }], new Map([['A', big]]))).toThrow(
      AmountOverflowError,
    );
    expect(() =>
      priceLines(
        [
          { productId: 'A', quantity: 1 },
          { productId: 'B', quantity: 1 },
        ],
        new Map([
          ['A', big],
          ['B', big + 2],
        ]),
      ),
    ).toThrow(AmountOverflowError);
  });
});
