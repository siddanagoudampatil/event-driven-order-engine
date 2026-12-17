import { BatchGetCommand, type DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb';
import { describe, expect, it } from 'vitest';
import { InventoryLookupIncompleteError, MalformedInventoryError, ProductNotFoundError } from '#src/errors';
import { DynamoInventoryRepository } from '#src/repositories/inventory';

/**
 * Unit tests for the inventory read path (getPrices). Reservation/release writes moved into
 * transactions in milestone 2; their shape and failure classification are covered by
 * test/unit/orderCreation.test.ts.
 */

/** A repository over a fake DynamoDB client that answers with `handler` and records every command. */
function setup(handler: (command: object) => unknown) {
  const calls: Array<{ command: object }> = [];
  const doc = {
    send: async (command: object) => {
      calls.push({ command });
      return handler(command);
    },
  } as unknown as DynamoDBDocumentClient;
  const repo = new DynamoInventoryRepository({ doc }, 'Inventory', async () => undefined);
  return { repo, calls };
}

const NOW = '2026-01-01T00:00:00.000Z';
/** A well-formed inventory item with the given counters. */
const item = (productId: string, available: number, reserved = 0) => ({
  productId,
  stock: available + reserved,
  reserved,
  available,
  priceCents: 1999,
  updatedAt: NOW,
});

describe('getPrices', () => {
  it('retries unprocessed keys before concluding a product is missing', async () => {
    let round = 0;
    const { repo, calls } = setup((cmd) => {
      if (!(cmd instanceof BatchGetCommand)) throw new Error('unexpected');
      round++;
      if (round === 1) {
        return {
          Responses: { Inventory: [item('A', 1)] },
          UnprocessedKeys: { Inventory: { Keys: [{ productId: 'B' }] } },
        };
      }
      return { Responses: { Inventory: [{ ...item('B', 1), priceCents: 250 }] } };
    });
    const prices = await repo.getPrices(['A', 'B', 'A']);
    expect([...prices]).toEqual([
      ['A', 1999],
      ['B', 250],
    ]);
    expect(calls).toHaveLength(2);
  });

  it('reports a lookup failure, not a missing product, when keys stay unprocessed', async () => {
    const { repo } = setup(() => ({
      Responses: { Inventory: [] },
      UnprocessedKeys: { Inventory: { Keys: [{ productId: 'A' }] } },
    }));
    await expect(repo.getPrices(['A'])).rejects.toBeInstanceOf(InventoryLookupIncompleteError);
  });

  it('reports ProductNotFound only for keys DynamoDB processed and did not return', async () => {
    const { repo } = setup(() => ({ Responses: { Inventory: [item('A', 1)] } }));
    await expect(repo.getPrices(['A', 'Z'])).rejects.toMatchObject({ productIds: ['Z'] });
  });

  it('propagates a DynamoDB failure instead of reporting a missing product', async () => {
    const { repo } = setup(() => {
      throw Object.assign(new Error('boom'), { name: 'InternalServerError' });
    });
    const err = await repo.getPrices(['A']).catch((e: unknown) => e);
    expect(err).not.toBeInstanceOf(ProductNotFoundError);
    expect(err).toMatchObject({ name: 'InternalServerError' });
  });

  it('fails explicitly on a legacy item without `available`', async () => {
    const { repo } = setup(() => ({
      Responses: { Inventory: [{ productId: 'A', stock: 5, reserved: 0, priceCents: 100, updatedAt: NOW }] },
    }));
    await expect(repo.getPrices(['A'])).rejects.toBeInstanceOf(MalformedInventoryError);
  });
});
