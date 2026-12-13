import {
  ConditionalCheckFailedException,
  TransactionCanceledException,
  type CancellationReason,
} from '@aws-sdk/client-dynamodb';
import {
  BatchGetCommand,
  GetCommand,
  TransactWriteCommand,
  UpdateCommand,
  type DynamoDBDocumentClient,
} from '@aws-sdk/lib-dynamodb';
import { describe, expect, it } from 'vitest';
import {
  AmbiguousWriteError,
  InsufficientStockError,
  InventoryContentionError,
  InventoryLookupIncompleteError,
  MalformedInventoryError,
  ProductNotFoundError,
  TooManyItemsError,
  WriteRejectedError,
} from '../../src/errors';
import { DynamoInventoryRepository } from '../../src/repositories/inventory';

type Handler = (command: object, client: 'doc' | 'docNoRetry') => unknown;

function setup(handler: Handler) {
  const calls: Array<{ client: 'doc' | 'docNoRetry'; command: object }> = [];
  const make = (client: 'doc' | 'docNoRetry') =>
    ({
      send: async (command: object) => {
        calls.push({ client, command });
        return handler(command, client);
      },
    }) as unknown as DynamoDBDocumentClient;
  const repo = new DynamoInventoryRepository(
    { doc: make('doc'), docNoRetry: make('docNoRetry') },
    'Inventory',
    async () => undefined,
  );
  return { repo, calls };
}

const NOW = '2026-01-01T00:00:00.000Z';
const item = (productId: string, available: number, reserved = 0) => ({
  productId,
  stock: available + reserved,
  reserved,
  available,
  priceCents: 1999,
  updatedAt: NOW,
});
const rawImage = (available: number) => ({
  productId: { S: 'P' },
  available: { N: String(available) },
  reserved: { N: '0' },
  stock: { N: String(available) },
});
const ccf = (image?: Record<string, unknown>) =>
  new ConditionalCheckFailedException({
    message: 'The conditional request failed',
    $metadata: {},
    ...(image !== undefined ? { Item: image as ConditionalCheckFailedException['Item'] } : {}),
  });
const cancelled = (reasons?: CancellationReason[]) =>
  new TransactionCanceledException({
    message: 'Transaction cancelled',
    $metadata: {},
    ...(reasons !== undefined ? { CancellationReasons: reasons } : {}),
  });
const timeout = () => Object.assign(new Error('socket timed out'), { name: 'TimeoutError' });
const writes = (calls: Array<{ command: object }>) =>
  calls.filter((c) => c.command instanceof UpdateCommand || c.command instanceof TransactWriteCommand);

describe('reserve: write shape', () => {
  it('uses one guarded UpdateItem on the no-retry client for a single product', async () => {
    const { repo, calls } = setup(() => ({}));
    await repo.reserve([{ productId: 'A', quantity: 2 }]);
    expect(calls).toHaveLength(1);
    const [call] = calls;
    expect(call?.client).toBe('docNoRetry');
    expect(call?.command).toBeInstanceOf(UpdateCommand);
    const input = (call?.command as UpdateCommand).input;
    expect(input.UpdateExpression).toContain('reserved = reserved + :q, available = available - :q');
    expect(input.ConditionExpression).toBe('attribute_exists(productId) AND available >= :q');
    expect(input.ExpressionAttributeValues?.[':q']).toBe(2);
    expect(input.ReturnValuesOnConditionCheckFailure).toBe('ALL_OLD');
  });

  it('aggregates duplicate products into one UpdateItem with the summed quantity', async () => {
    const { repo, calls } = setup(() => ({}));
    await repo.reserve([
      { productId: 'A', quantity: 2 },
      { productId: 'A', quantity: 3 },
    ]);
    expect(calls).toHaveLength(1);
    expect((calls[0]?.command as UpdateCommand).input.ExpressionAttributeValues?.[':q']).toBe(5);
  });

  it('uses one TransactWriteItems with one update per distinct product and a request token', async () => {
    const { repo, calls } = setup(() => ({}));
    await repo.reserve([
      { productId: 'A', quantity: 1 },
      { productId: 'B', quantity: 2 },
      { productId: 'A', quantity: 1 },
    ]);
    expect(calls).toHaveLength(1);
    expect(calls[0]?.client).toBe('doc');
    const input = (calls[0]?.command as TransactWriteCommand).input;
    expect(input.ClientRequestToken).toMatch(/^[0-9a-f-]{36}$/);
    expect(input.TransactItems?.map((t) => [t.Update?.Key?.['productId'], t.Update?.ExpressionAttributeValues?.[':q']])).toEqual([
      ['A', 2],
      ['B', 2],
    ]);
  });

  it('rejects more than 100 distinct products before writing anything', async () => {
    const { repo, calls } = setup(() => ({}));
    const lines = Array.from({ length: 101 }, (_, i) => ({ productId: `P${i}`, quantity: 1 }));
    await expect(repo.reserve(lines)).rejects.toBeInstanceOf(TooManyItemsError);
    expect(calls).toHaveLength(0);
  });

  it('release is the guarded inverse', async () => {
    const { repo, calls } = setup(() => ({}));
    await repo.release([{ productId: 'A', quantity: 2 }]);
    const input = (calls[0]?.command as UpdateCommand).input;
    expect(calls[0]?.client).toBe('docNoRetry');
    expect(input.UpdateExpression).toContain('reserved = reserved - :q, available = available + :q');
    expect(input.ConditionExpression).toBe('attribute_exists(productId) AND reserved >= :q');
  });
});

describe('reserve: single-item failure classification', () => {
  it('maps a failed condition whose item image shows available < q to InsufficientStock, without a follow-up read', async () => {
    const { repo, calls } = setup((cmd) => {
      if (cmd instanceof UpdateCommand) throw ccf(rawImage(0));
      throw new Error('unexpected command');
    });
    const err = await repo.reserve([{ productId: 'P', quantity: 1 }]).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(InsufficientStockError);
    expect(err).toMatchObject({ productId: 'P', evidence: 'condition-image', availableAtFailure: 0 });
    expect(calls).toHaveLength(1);
  });

  it('does not report insufficient stock when the image shows enough stock', async () => {
    const { repo } = setup(() => {
      throw ccf(rawImage(5));
    });
    await expect(repo.reserve([{ productId: 'P', quantity: 1 }])).rejects.toBeInstanceOf(WriteRejectedError);
  });

  it('maps an image without `available` (legacy item) to MalformedInventory', async () => {
    const { repo } = setup(() => {
      throw ccf({ productId: { S: 'P' }, stock: { N: '10' } });
    });
    await expect(repo.reserve([{ productId: 'P', quantity: 1 }])).rejects.toBeInstanceOf(MalformedInventoryError);
  });

  it('without an image, a missing item is ProductNotFound', async () => {
    const { repo } = setup((cmd) => {
      if (cmd instanceof UpdateCommand) throw ccf();
      if (cmd instanceof GetCommand) return {};
      throw new Error('unexpected');
    });
    await expect(repo.reserve([{ productId: 'P', quantity: 1 }])).rejects.toBeInstanceOf(ProductNotFoundError);
  });

  it('without an image, a well-formed item means the stock clause failed (elimination), regardless of current stock', async () => {
    const { repo, calls } = setup((cmd) => {
      if (cmd instanceof UpdateCommand) throw ccf();
      // Current stock is plentiful (released since): still insufficient AT failure time,
      // because attribute_exists held and the item is well-formed.
      if (cmd instanceof GetCommand) return { Item: item('P', 50) };
      throw new Error('unexpected');
    });
    const err = await repo.reserve([{ productId: 'P', quantity: 1 }]).catch((e: unknown) => e);
    expect(err).toMatchObject({ productId: 'P', evidence: 'elimination' });
    expect(err).toBeInstanceOf(InsufficientStockError);
    expect((calls[1]?.command as GetCommand).input.ConsistentRead).toBe(true);
  });

  it('without an image, a failed diagnostic read is not reported as insufficient stock', async () => {
    const { repo } = setup((cmd) => {
      if (cmd instanceof UpdateCommand) throw ccf();
      throw timeout();
    });
    await expect(repo.reserve([{ productId: 'P', quantity: 1 }])).rejects.toBeInstanceOf(WriteRejectedError);
  });

  it('treats a timeout as ambiguous (no automatic retry, no stock verdict)', async () => {
    const { repo, calls } = setup(() => {
      throw timeout();
    });
    await expect(repo.reserve([{ productId: 'P', quantity: 1 }])).rejects.toBeInstanceOf(AmbiguousWriteError);
    expect(calls).toHaveLength(1);
  });

  it.each(['InternalServerError', 'ServiceUnavailable', 'ECONNRESET'])('treats %s as ambiguous', async (name) => {
    const { repo } = setup(() => {
      throw Object.assign(new Error(name), { name });
    });
    await expect(repo.reserve([{ productId: 'P', quantity: 1 }])).rejects.toBeInstanceOf(AmbiguousWriteError);
  });

  it('treats throttling as definite contention, not insufficient stock', async () => {
    const { repo } = setup(() => {
      throw Object.assign(new Error('slow down'), { name: 'ThrottlingException' });
    });
    await expect(repo.reserve([{ productId: 'P', quantity: 1 }])).rejects.toBeInstanceOf(InventoryContentionError);
  });
});

describe('reserve: transaction cancellation classification', () => {
  const two = [
    { productId: 'A', quantity: 1 },
    { productId: 'B', quantity: 1 },
  ];

  it('uses the per-item cancellation reason and image to name the out-of-stock product', async () => {
    const { repo, calls } = setup(() => {
      throw cancelled([{ Code: 'None' }, { Code: 'ConditionalCheckFailed', Item: rawImage(0) }]);
    });
    const err = await repo.reserve(two).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(InsufficientStockError);
    expect(err).toMatchObject({ productId: 'B', evidence: 'condition-image' });
    expect(writes(calls)).toHaveLength(1);
  });

  it('never turns a TransactionConflict into a 409, even if stock would look low on a follow-up read', async () => {
    const { repo, calls } = setup((cmd) => {
      if (cmd instanceof TransactWriteCommand) {
        throw cancelled([{ Code: 'None' }, { Code: 'TransactionConflict' }]);
      }
      if (cmd instanceof GetCommand) return { Item: item('B', 0, 1) };
      throw new Error('unexpected');
    });
    await expect(repo.reserve(two)).rejects.toBeInstanceOf(InventoryContentionError);
    expect(calls.some((c) => c.command instanceof GetCommand)).toBe(false);
  });

  it('treats a cancellation without reasons as unexplained (not insufficient stock)', async () => {
    const { repo, calls } = setup((cmd) => {
      if (cmd instanceof TransactWriteCommand) throw cancelled();
      if (cmd instanceof GetCommand) return { Item: item('A', 0, 1) };
      throw new Error('unexpected');
    });
    await expect(repo.reserve(two)).rejects.toBeInstanceOf(WriteRejectedError);
    expect(calls.some((c) => c.command instanceof GetCommand)).toBe(false);
  });

  it('treats cancellation reasons of the wrong length or with only None codes as unexplained', async () => {
    for (const reasons of [[{ Code: 'ConditionalCheckFailed' }], [{ Code: 'None' }, { Code: 'None' }]]) {
      const { repo } = setup(() => {
        throw cancelled(reasons);
      });
      await expect(repo.reserve(two)).rejects.toBeInstanceOf(WriteRejectedError);
    }
  });

  it('treats a non-cancellation transaction error (in progress / timeout) as ambiguous', async () => {
    for (const name of ['TransactionInProgressException', 'TimeoutError']) {
      const { repo } = setup(() => {
        throw Object.assign(new Error(name), { name });
      });
      await expect(repo.reserve(two)).rejects.toBeInstanceOf(AmbiguousWriteError);
    }
  });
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
