/**
 * Unit tests for the outbox relay, message parsing and PaymentWorker.handle, with fake DynamoDB
 * and SQS clients.
 */

import type { Message, SQSClient } from '@aws-sdk/client-sqs';
import { ChangeMessageVisibilityCommand, DeleteMessageCommand } from '@aws-sdk/client-sqs';
import { QueryCommand, UpdateCommand, type DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb';
import { describe, expect, it, vi } from 'vitest';
import { orderCreatedOutboxRecord, toEnvelope } from '#src/domain/events';
import { AmbiguousWriteError } from '#src/errors';
import { createLogger } from '#src/logger';
import { SimulatedPaymentGateway } from '#src/payments/paymentGateway';
import { OutboxRelay, type BatchEntry } from '#src/relay/outboxRelay';
import { EventAlreadyProcessedError, type ProcessedEvent, type SagaRepository } from '#src/repositories/saga';
import type { Order } from '#src/types';
import { parseMessageBody, PaymentWorker } from '#src/worker/paymentWorker';

const log = createLogger('silent');
/** An INVENTORY_RESERVED order whose id is derived from `i`. */
const order = (i = 0, customerId = 'cust'): Order => ({
  orderId: `11111111-1111-4111-8111-${String(i).padStart(12, '0')}`,
  customerId,
  items: [{ productId: 'P', quantity: 1, unitPriceCents: 100 }],
  totalAmountCents: 100,
  status: 'INVENTORY_RESERVED',
  createdAt: '2026-01-01T00:00:00.000Z',
  updatedAt: '2026-01-01T00:00:00.000Z',
});
/** The pending ORDER_CREATED outbox record for order `i`. */
const record = (i: number) =>
  orderCreatedOutboxRecord(order(i), `22222222-2222-4222-8222-${String(i).padStart(12, '0')}`, 1);

describe('OutboxRelay', () => {
  /**
   * A relay over `total` pending records served `pageSize` at a time, with a sender that accepts
   * entries per `accept`.
   */
  function setup(total: number, pageSize: number, accept: (e: BatchEntry, i: number) => boolean) {
    const records = Array.from({ length: total }, (_, i) => record(i));
    const cleared: string[] = [];
    const doc = {
      send: async (cmd: object) => {
        if (cmd instanceof QueryCommand) {
          const start = Number((cmd.input.ExclusiveStartKey as { i?: number } | undefined)?.i ?? 0);
          const page = records.slice(start, start + pageSize);
          return {
            Items: page,
            ...(start + pageSize < records.length ? { LastEvaluatedKey: { i: start + pageSize } } : {}),
          };
        }
        if (cmd instanceof UpdateCommand) {
          cleared.push(String(cmd.input.Key?.['eventId']));
          expect(cmd.input.ConditionExpression).toBe('attribute_exists(pendingShard)');
          return {};
        }
        throw new Error('unexpected');
      },
    } as unknown as DynamoDBDocumentClient;
    const batches: number[] = [];
    const relay = new OutboxRelay({
      doc,
      outboxTable: 'Outbox',
      shards: 1,
      log,
      pageSize,
      sender: {
        sendBatch: async (entries) => {
          batches.push(entries.length);
          return {
            successful: entries.filter(accept).map((e) => e.id),
            failed: entries.filter((e, i) => !accept(e, i)).map((e) => ({ id: e.id, code: 'X', senderFault: false })),
          };
        },
      },
    });
    return { relay, cleared, batches, records };
  }

  it('pages through the index and sends batches of at most 10', async () => {
    const { relay, cleared, batches } = setup(23, 15, () => true);
    expect(await relay.runOnce()).toEqual({ published: 23, failed: 0 });
    expect(batches).toEqual([10, 5, 8]);
    expect(cleared).toHaveLength(23);
  });

  it('clears only the entries reported successful', async () => {
    const { relay, cleared, records } = setup(4, 10, (_e, i) => i !== 2);
    expect(await relay.runOnce()).toEqual({ published: 3, failed: 1 });
    expect(cleared).not.toContain(records[2]?.eventId);
    expect(cleared).toHaveLength(3);
  });

  it('the message body is the envelope, without relay bookkeeping', () => {
    const env = toEnvelope({ ...record(1), publishedAt: '2026-01-01T00:00:00.000Z' });
    expect(Object.keys(env).sort()).toEqual(['eventId', 'eventType', 'occurredAt', 'orderId', 'payload', 'schemaVersion']);
  });
});

describe('parseMessageBody', () => {
  const body = JSON.stringify(toEnvelope(record(1)));
  it('accepts a valid ORDER_CREATED envelope', () => {
    expect(parseMessageBody(body).ok).toBe(true);
  });
  it.each([
    ['not JSON', '{x'],
    ['unknown event type', JSON.stringify({ ...JSON.parse(body), eventType: 'ORDER_SHIPPED' })],
    ['future schema version', JSON.stringify({ ...JSON.parse(body), schemaVersion: 2 })],
    ['extra fields', JSON.stringify({ ...JSON.parse(body), extra: 1 })],
  ])('rejects %s', (_n, b) => {
    expect(parseMessageBody(b).ok).toBe(false);
  });
});

describe('parseMessageBody: bounded rejection detail', () => {
  const base = JSON.parse(JSON.stringify(toEnvelope(record(1)))) as Record<string, unknown> & { payload: Record<string, unknown> };

  it('rejects oversized payload items with one short reason', () => {
    const body = JSON.stringify({ ...base, payload: { ...base.payload, items: Array.from({ length: 80_000 }, () => ({})) } });
    expect(body.length).toBeGreaterThan(200_000); // within the 256 KiB SQS limit
    const r = parseMessageBody(body);
    expect(r.ok).toBe(false);
    if (r.ok) return;
    expect(r.reason).toMatch(/^invalid envelope: payload\.items: /);
    expect(r.reason.length).toBeLessThan(300);
  });

  it('caps the number of issues and the length of the reason', () => {
    const items = Array.from({ length: 97 }, () => ({ productId: 'x'.repeat(500), quantity: 'bad', unitPriceCents: -1 }));
    const r = parseMessageBody(JSON.stringify({ ...base, payload: { ...base.payload, items } }));
    expect(r.ok).toBe(false);
    if (r.ok) return;
    expect(r.reason).toMatch(/\(\+\d+ more\)$/);
    expect(r.reason.length).toBeLessThan(700);
  });

  it('does not echo long or non-string ids and event types into logs', () => {
    const r = parseMessageBody(JSON.stringify({ ...base, eventId: 'e'.repeat(10_000), orderId: [1, 2, 3], eventType: 't'.repeat(10_000) }));
    expect(r).toEqual({ ok: false, reason: 'unknown event type (not a short string)' });
  });
});

describe('PaymentWorker.handle', () => {
  /**
   * A worker over a fake SQS client that records commands, a fixed order, a claim that always
   * succeeds and the given saga overrides.
   */
  function setup(saga: Partial<SagaRepository>, o: Order = order(1)) {
    const sent: object[] = [];
    const sqs = { send: async (cmd: object) => void sent.push(cmd) } as unknown as SQSClient;
    const gateway = new SimulatedPaymentGateway(1_000_000);
    const worker = new PaymentWorker({
      sqs,
      queueUrl: 'q',
      orders: { get: async () => o },
      saga: { getProcessed: async () => undefined, apply: async () => undefined, ...saga },
      claims: { claim: async () => 'applied', cancelExpired: async () => 'conflict' },
      gateway,
      settings: { waitTimeSeconds: 0, maxMessages: 10, visibilityTimeoutSeconds: 30, retryDelaySeconds: 3, maxProcessingSeconds: 60 },
      log,
    });
    /** An SQS message carrying `b`, with the given receive count. */
    const message = (receiveCount = 1, b = JSON.stringify(toEnvelope(record(1)))): Message => ({
      MessageId: 'm',
      ReceiptHandle: 'rh',
      Body: b,
      Attributes: { ApproximateReceiveCount: String(receiveCount) },
    });
    /** How many DeleteMessage calls the worker made. */
    const deletes = () => sent.filter((c) => c instanceof DeleteMessageCommand).length;
    return { worker, gateway, sent, message, deletes };
  }
  const processed: ProcessedEvent = {
    eventId: '22222222-2222-4222-8222-000000000001',
    eventType: 'ORDER_CREATED',
    orderId: order(1).orderId,
    outcome: 'PAID',
    processedAt: '2026-01-01T00:00:00.000Z',
  };

  it('acks a duplicate without calling the gateway', async () => {
    const f = setup({ getProcessed: async () => processed });
    expect(await f.worker.handle(f.message())).toBe('duplicate');
    expect(f.gateway.calls).toHaveLength(0);
    expect(f.deletes()).toBe(1);
  });

  it('charges with the persisted amount and the order-derived key', async () => {
    const f = setup({});
    expect(await f.worker.handle(f.message(3))).toBe('paid');
    expect(f.gateway.calls[0]).toMatchObject({ idempotencyKey: `order-${order(1).orderId}`, amountCents: 100, deliveryAttempt: 3 });
  });

  it('acks when the saga write reports the event as already processed (concurrent duplicate)', async () => {
    const f = setup({ apply: async () => { throw new EventAlreadyProcessedError('x'); } });
    expect(await f.worker.handle(f.message())).toBe('duplicate');
    expect(f.deletes()).toBe(1);
  });

  it('ambiguous saga write: deletes only after a consistent read shows it committed', async () => {
    const reads = vi.fn<(id: string) => Promise<ProcessedEvent | undefined>>()
      .mockResolvedValueOnce(undefined)
      .mockResolvedValueOnce(processed);
    const f = setup({ getProcessed: reads, apply: async () => { throw new AmbiguousWriteError('sagaPayment', ['P']); } });
    expect(await f.worker.handle(f.message())).toBe('paid');
    expect(f.deletes()).toBe(1);

    const g = setup({ apply: async () => { throw new AmbiguousWriteError('sagaPayment', ['P']); } });
    expect(await g.worker.handle(g.message())).toBe('failed');
    expect(g.deletes()).toBe(0);
  });

  it('transient payment failure: no delete, visibility shortened to the retry delay', async () => {
    const f = setup({}, order(1, 'flaky-x'));
    expect(await f.worker.handle(f.message(1))).toBe('retry');
    expect(f.deletes()).toBe(0);
    const change = f.sent.find((c) => c instanceof ChangeMessageVisibilityCommand) as ChangeMessageVisibilityCommand;
    expect(change.input.VisibilityTimeout).toBe(3);
  });

  it('oversized message: invalid, neither deleted nor charged (same redrive path as other invalid messages)', async () => {
    const f = setup({});
    const env = JSON.parse(JSON.stringify(toEnvelope(record(1)))) as { payload: Record<string, unknown> };
    const big = JSON.stringify({ ...env, payload: { ...env.payload, items: Array.from({ length: 80_000 }, () => ({})) } });
    expect(await f.worker.handle(f.message(1, big))).toBe('invalid');
    expect(f.sent).toHaveLength(0);
    expect(f.gateway.calls).toHaveLength(0);
  });

  it('invalid message: neither deleted nor charged (left for redrive)', async () => {
    const f = setup({});
    expect(await f.worker.handle(f.message(1, 'garbage'))).toBe('invalid');
    expect(f.sent).toHaveLength(0);
    expect(f.gateway.calls).toHaveLength(0);
  });

  it('an order that already left INVENTORY_RESERVED is acknowledged without charging', async () => {
    const f = setup({}, { ...order(1), status: 'PAID' });
    expect(await f.worker.handle(f.message())).toBe('stale');
    expect(f.gateway.calls).toHaveLength(0);
    expect(f.deletes()).toBe(1);
  });
});
