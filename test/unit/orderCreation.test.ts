/**
 * Unit tests for the order-creation transaction: its shape, its retry loop and how cancellations
 * become domain errors.
 */

import { TransactionCanceledException, type CancellationReason } from '@aws-sdk/client-dynamodb';
import { TransactWriteCommand, type DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb';
import { describe, expect, it } from 'vitest';
import { orderCreatedOutboxRecord } from '#src/domain/events';
import {
  AmbiguousWriteError,
  IdempotencyKeyConflictError,
  InsufficientStockError,
  InventoryContentionError,
  MalformedInventoryError,
  OrderAlreadyExistsError,
  ProductNotFoundError,
  TooManyItemsError,
  WriteRejectedError,
} from '#src/errors';
import {
  buildOrderCreationTransaction,
  DynamoOrderCreationWriter,
  type OrderCreationAttempt,
} from '#src/repositories/orderCreation';
import { backoffDelayMs, classifyCancellation } from '#src/repositories/transactions';
import { MAX_DISTINCT_PRODUCTS_PER_ORDER, type Order } from '#src/types';

const NOW = '2026-01-01T00:00:00.000Z';
const TABLES = { inventory: 'Inventory', orders: 'Orders', outbox: 'Outbox', idempotency: 'IdempotencyKeys' };
const POLICY = { maxAttempts: 4, baseDelayMs: 10, maxDelayMs: 100 };

/** A creation attempt with `productCount` products, with or without an idempotency record. */
function attempt(productCount = 2, keyed = true): OrderCreationAttempt {
  const lines = Array.from({ length: productCount }, (_, i) => ({ productId: `P${i}`, quantity: i + 1 }));
  const order: Order = {
    orderId: '11111111-1111-4111-8111-111111111111',
    customerId: 'c',
    items: lines.map((l) => ({ ...l, unitPriceCents: 100 })),
    totalAmountCents: lines.reduce((s, l) => s + l.quantity * 100, 0),
    status: 'INVENTORY_RESERVED',
    createdAt: NOW,
    updatedAt: NOW,
  };
  return {
    order,
    lines,
    event: orderCreatedOutboxRecord(order, '22222222-2222-4222-8222-222222222222', 4),
    ...(keyed
      ? {
          idempotency: {
            keyHash: 'a'.repeat(64),
            requestHash: 'b'.repeat(64),
            orderId: order.orderId,
            createdAt: NOW,
            expiresAt: '2026-01-02T00:00:00.000Z',
            expiresAtEpochSeconds: 1_767_312_000,
          },
        }
      : {}),
    claimCutoffEpochSeconds: 1_767_225_600,
    clientRequestToken: 'token-1',
  };
}

describe('buildOrderCreationTransaction', () => {
  it('keyed: n guarded updates + order Put + outbox Put + idempotency Put, with the token', () => {
    const { input, actions } = buildOrderCreationTransaction(TABLES, attempt(2));
    expect(input.ClientRequestToken).toBe('token-1');
    const items = input.TransactItems ?? [];
    expect(items).toHaveLength(5);
    expect(actions.map((a) => a.kind)).toEqual(['inventory', 'inventory', 'order', 'outbox', 'idempotency']);
    expect(items[0]?.Update).toMatchObject({
      TableName: 'Inventory',
      Key: { productId: 'P0' },
      ConditionExpression: 'attribute_exists(productId) AND available >= :q',
      UpdateExpression: 'SET reserved = reserved + :q, available = available - :q, updatedAt = :now',
      ExpressionAttributeValues: { ':q': 1, ':now': NOW },
      ReturnValuesOnConditionCheckFailure: 'ALL_OLD',
    });
    expect(items[2]?.Put).toMatchObject({
      TableName: 'Orders',
      ConditionExpression: 'attribute_not_exists(orderId)',
      Item: { status: 'INVENTORY_RESERVED' },
    });
    expect(items[3]?.Put).toMatchObject({
      TableName: 'Outbox',
      ConditionExpression: 'attribute_not_exists(eventId)',
      Item: { eventType: 'ORDER_CREATED', schemaVersion: 1, pendingShard: expect.stringMatching(/^P#/) },
    });
    expect(items[4]?.Put).toMatchObject({
      TableName: 'IdempotencyKeys',
      ConditionExpression: 'attribute_not_exists(keyHash) OR expiresAtEpochSeconds <= :cutoff',
      ExpressionAttributeValues: { ':cutoff': 1_767_225_600 },
    });
  });

  it('unkeyed: no idempotency Put', () => {
    const { input } = buildOrderCreationTransaction(TABLES, attempt(3, false));
    expect(input.TransactItems).toHaveLength(5);
    expect(input.TransactItems?.some((i) => i.Put?.TableName === 'IdempotencyKeys')).toBe(false);
  });

  it(`fits ${MAX_DISTINCT_PRODUCTS_PER_ORDER} products in exactly 100 actions and rejects one more`, () => {
    expect(MAX_DISTINCT_PRODUCTS_PER_ORDER).toBe(97);
    expect(buildOrderCreationTransaction(TABLES, attempt(97)).input.TransactItems).toHaveLength(100);
    expect(() => buildOrderCreationTransaction(TABLES, attempt(98))).toThrow(TooManyItemsError);
  });
});

describe('classifyCancellation', () => {
  /** A TransactionCanceledException-like error with one reason per code. */
  const err = (codes: string[]) => ({ CancellationReasons: codes.map((Code) => ({ Code })) });
  it.each([
    [['None', 'TransactionConflict', 'None'], 'retryable'],
    [['ThrottlingError', 'None', 'None'], 'retryable'],
    [['ProvisionedThroughputExceeded', 'None', 'None'], 'retryable'],
    [['ConditionalCheckFailed', 'TransactionConflict', 'None'], 'cancelled'],
    [['None', 'None', 'None'], 'cancelled'],
    [['ValidationError', 'None', 'None'], 'cancelled'],
  ])('%j -> %s', (codes, kind) => {
    expect(classifyCancellation(err(codes), 3).kind).toBe(kind);
  });
  it('reasons of the wrong length are unexplained (cancelled, never retried as stock)', () => {
    expect(classifyCancellation(err(['TransactionConflict']), 3).kind).toBe('cancelled');
  });
});

describe('backoffDelayMs (full jitter)', () => {
  it('is bounded by min(max, base * 2^(n-1))', () => {
    expect(backoffDelayMs(1, POLICY, () => 0.999)).toBe(9);
    expect(backoffDelayMs(3, POLICY, () => 0.999)).toBe(39);
    expect(backoffDelayMs(10, POLICY, () => 0.999)).toBe(99);
    expect(backoffDelayMs(10, POLICY, () => 0)).toBe(0);
  });
});

describe('DynamoOrderCreationWriter: retries and cancellation mapping', () => {
  /** A TransactionCanceledException with the given per-action reasons. */
  const cancelled = (reasons: CancellationReason[]) =>
    new TransactionCanceledException({ message: 'cancelled', $metadata: {}, CancellationReasons: reasons });
  const none = { Code: 'None' };
  /** A ConditionalCheckFailed reason, optionally with the item image DynamoDB returns. */
  const ccf = (Item?: CancellationReason['Item']) => ({ Code: 'ConditionalCheckFailed', ...(Item ? { Item } : {}) });
  /** A raw (marshalled) inventory item image with the given `available` count. */
  const image = (available: number) => ({
    productId: { S: 'P1' },
    available: { N: String(available) },
    reserved: { N: '0' },
    stock: { N: String(available) },
  });

  /**
   * A writer whose fake client throws each queued error in turn and otherwise succeeds; `raw`
   * answers the diagnostic read.
   */
  function setup(responses: Array<unknown>, raw?: Record<string, unknown>) {
    const sent: TransactWriteCommand[] = [];
    const sleeps: number[] = [];
    const client = {
      send: async (cmd: TransactWriteCommand) => {
        sent.push(cmd);
        const next = responses.shift();
        if (next instanceof Error) throw next;
        return {};
      },
    } as unknown as DynamoDBDocumentClient;
    const writer = new DynamoOrderCreationWriter({ docNoRetry: client }, TABLES, POLICY, async () => raw, {
      sleep: async (ms) => void sleeps.push(ms),
      random: () => 0.5,
    });
    return { writer, sent, sleeps };
  }
  /**
   * Five reasons, all None except `reason` at index `at`; for the keyed 2-product attempt: [P0, P1,
   * order, outbox, idempotency].
   */
  const reasons = (at: number, reason: CancellationReason) => [none, none, none, none, none].map((r, i) => (i === at ? reason : r));

  it('retries a TransactionConflict with the identical input (same token, same items), then succeeds', async () => {
    const { writer, sent, sleeps } = setup([cancelled(reasons(1, { Code: 'TransactionConflict' })), undefined]);
    await writer.create(attempt());
    expect(sent).toHaveLength(2);
    expect(sent[1]?.input).toBe(sent[0]?.input);
    expect(sent[1]?.input.ClientRequestToken).toBe('token-1');
    expect(sleeps).toEqual([5]);
  });

  it.each(['TransactionInProgressException', 'ThrottlingException', 'ProvisionedThroughputExceededException'])(
    'retries %s',
    async (name) => {
      const { writer, sent } = setup([Object.assign(new Error(name), { name }), undefined]);
      await writer.create(attempt());
      expect(sent).toHaveLength(2);
    },
  );

  it('an exhausted retry budget is contention (503), never insufficient stock', async () => {
    /** A cancellation whose only reason is a TransactionConflict on the first product. */
    const conflict = () => cancelled(reasons(0, { Code: 'TransactionConflict' }));
    const { writer, sent } = setup([conflict(), conflict(), conflict(), conflict()]);
    const err = await writer.create(attempt()).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(InventoryContentionError);
    expect(sent).toHaveLength(POLICY.maxAttempts);
  });

  it('a failed reserve condition with an image showing available < q is a 409 naming that product', async () => {
    const { writer, sent } = setup([cancelled(reasons(1, ccf(image(1))))]);
    const err = await writer.create(attempt()).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(InsufficientStockError);
    expect(err).toMatchObject({ productId: 'P1', requested: 2, availableAtFailure: 1, evidence: 'condition-image' });
    expect(sent).toHaveLength(1);
  });

  it('a reserve condition failure whose image shows enough stock is not a 409', async () => {
    const { writer } = setup([cancelled(reasons(1, ccf(image(50))))]);
    expect(await writer.create(attempt()).catch((e: unknown) => e)).toBeInstanceOf(WriteRejectedError);
  });

  it('without an image: missing item -> 404, malformed -> MalformedInventory, well-formed -> stock (elimination)', async () => {
    expect(await setup([cancelled(reasons(0, ccf()))], undefined).writer.create(attempt()).catch((e: unknown) => e)).toBeInstanceOf(
      ProductNotFoundError,
    );
    const legacy = { productId: 'P0', stock: 5, reserved: 0, priceCents: 1, updatedAt: NOW };
    expect(await setup([cancelled(reasons(0, ccf()))], legacy).writer.create(attempt()).catch((e: unknown) => e)).toBeInstanceOf(
      MalformedInventoryError,
    );
    const ok = { ...legacy, available: 5 }; // current value is never the evidence
    expect(await setup([cancelled(reasons(0, ccf()))], ok).writer.create(attempt()).catch((e: unknown) => e)).toBeInstanceOf(
      InsufficientStockError,
    );
  });

  it('the idempotency condition wins over a simultaneous stock failure', async () => {
    const r = reasons(4, ccf());
    r[0] = ccf(image(0));
    const { writer } = setup([cancelled(r)]);
    expect(await writer.create(attempt()).catch((e: unknown) => e)).toBeInstanceOf(IdempotencyKeyConflictError);
  });

  it('maps an order-id collision to OrderAlreadyExists', async () => {
    const { writer } = setup([cancelled(reasons(2, ccf()))]);
    expect(await writer.create(attempt()).catch((e: unknown) => e)).toBeInstanceOf(OrderAlreadyExistsError);
  });

  it('a conflict on one product plus a failed condition elsewhere is decided by the condition, not retried', async () => {
    const r = reasons(0, { Code: 'TransactionConflict' });
    r[1] = ccf(image(0));
    const { writer, sent } = setup([cancelled(r)]);
    expect(await writer.create(attempt()).catch((e: unknown) => e)).toMatchObject({ productId: 'P1' });
    expect(sent).toHaveLength(1);
  });

  it('a cancellation with no usable reasons is unexplained, never 409', async () => {
    const { writer } = setup([new TransactionCanceledException({ message: 'x', $metadata: {} })]);
    expect(await writer.create(attempt()).catch((e: unknown) => e)).toBeInstanceOf(WriteRejectedError);
  });

  it('a timeout is ambiguous and is not retried here (the service resolves it)', async () => {
    const { writer, sent } = setup([Object.assign(new Error('socket timed out'), { name: 'TimeoutError' })]);
    expect(await writer.create(attempt()).catch((e: unknown) => e)).toBeInstanceOf(AmbiguousWriteError);
    expect(sent).toHaveLength(1);
  });
});
