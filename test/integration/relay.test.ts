/**
 * Integration tests for the outbox relay against LocalStack: pagination, partial batch failures
 * and a crash between send and clear.
 */

import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, beforeEach, describe, expect, inject, it } from 'vitest';
import { SimulatedPaymentGateway } from '#src/payments/paymentGateway';
import { SqsMessageSender, type BatchEntry, type MessageSender } from '#src/relay/outboxRelay';
import { OrderEventEnvelopeSchema } from '#src/types';
import { Harness, postOrder } from './harness';

/** A product id unique to this run. */
const pid = (name: string) => `${name}-${randomUUID().slice(0, 8)}`;

describe.skipIf(!inject('localstackReachable'))('outbox relay against LocalStack', () => {
  const h = new Harness('relay');
  let base: string;

  beforeAll(async () => {
    await h.createTables();
    await h.createQueues();
    base = await h.startApp();
  });
  afterAll(() => h.destroy());
  beforeEach(async () => {
    // Each test starts from no pending events and empty queues.
    await h.drainRelay();
    await h.purgeQueues();
  });

  /** Seeds a product with `n` units and creates `n` one-unit orders for it through the API. */
  async function createOrders(n: number, customer = 'relay') {
    const p = pid('RELAY');
    await h.seed([{ productId: p, stock: n, priceCents: 100 }]);
    const ids: string[] = [];
    for (let i = 0; i < n; i++) {
      const res = await postOrder(base, { customerId: `${customer}-${i}`, items: [{ productId: p, quantity: 1 }] });
      expect(res.status).toBe(201);
      ids.push(String(res.body['orderId']));
    }
    return { productId: p, orderIds: ids };
  }
  /** Outbox records still waiting to be published. */
  const pending = async () => (await h.scanAll(h.tables.outbox)).filter((r) => r['pendingShard'] !== undefined);

  it('publishes every pending record (paginated query, batches of <= 10) and clears it', async () => {
    const { orderIds } = await createOrders(25);
    const outbox = (await h.scanAll(h.tables.outbox)).filter((r) => orderIds.includes(String(r['orderId'])));
    expect(outbox).toHaveLength(25);

    const batchSizes: number[] = [];
    const real = new SqsMessageSender(h.sqs, h.queueUrl);
    const counting: MessageSender = {
      sendBatch: (entries) => {
        batchSizes.push(entries.length);
        return real.sendBatch(entries);
      },
    };
    const result = await h.makeRelay({ sender: counting, pageSize: 3 }).runOnce();
    expect(result).toEqual({ published: 25, failed: 0 });
    expect(Math.max(...batchSizes)).toBeLessThanOrEqual(10);
    expect(await pending()).toHaveLength(0);
    expect((await h.scanAll(h.tables.outbox)).every((r) => typeof r['publishedAt'] === 'string')).toBe(true);

    const messages = await h.peekAll(h.queueUrl, 5);
    const envelopes = messages.map((m) => OrderEventEnvelopeSchema.parse(JSON.parse(m.Body ?? '')));
    expect(new Set(envelopes.map((e) => e.eventId))).toEqual(new Set(outbox.map((r) => String(r['eventId']))));
    expect(envelopes.every((e) => e.eventType === 'ORDER_CREATED' && e.schemaVersion === 1)).toBe(true);
    expect(new Set(envelopes.map((e) => e.orderId))).toEqual(new Set(orderIds));

    expect(await h.makeRelay().runOnce()).toEqual({ published: 0, failed: 0 });
  });

  it('mixed-success batch: clears only entries SQS accepted; failed ones stay pending and go out later', async () => {
    await createOrders(6);
    const real = new SqsMessageSender(h.sqs, h.queueUrl);
    const rejected = new Set<string>();
    const flaky: MessageSender = {
      /** Sends every other entry for real and reports the rest as failed. */
      async sendBatch(entries: readonly BatchEntry[]) {
        const accept = entries.filter((_, i) => i % 2 === 0);
        const reject = entries.filter((_, i) => i % 2 === 1);
        reject.forEach((e) => rejected.add(e.id));
        const r = await real.sendBatch(accept);
        return {
          successful: r.successful,
          failed: [...r.failed, ...reject.map((e) => ({ id: e.id, code: 'InternalError', senderFault: false }))],
        };
      },
    };
    const first = await h.makeRelay({ sender: flaky }).runOnce();
    expect(first.failed).toBe(rejected.size);
    expect(rejected.size).toBeGreaterThan(0);
    expect(new Set((await pending()).map((r) => String(r['eventId'])))).toEqual(rejected);

    const second = await h.makeRelay().runOnce();
    expect(second).toEqual({ published: rejected.size, failed: 0 });
    expect(await pending()).toHaveLength(0);
    const ids = (await h.peekAll(h.queueUrl, 4)).map((m) => JSON.parse(m.Body ?? '{}').eventId as string);
    expect(ids).toHaveLength(6); // each event sent exactly once
    expect(new Set(ids).size).toBe(6);
  });

  it('crash after send, before clear: the event is re-sent with the same eventId and the worker applies it once', async () => {
    const { productId, orderIds } = await createOrders(3, 'crash');
    let crashed: readonly string[] = [];
    const crashing = h.makeRelay({
      afterSend: async (ids) => {
        if (crashed.length === 0) {
          crashed = ids;
          throw new Error('simulated relay crash after SendMessageBatch');
        }
      },
    });
    await expect(crashing.runOnce()).rejects.toThrow('simulated relay crash');
    expect(crashed.length).toBeGreaterThan(0);
    expect(await pending()).toHaveLength(3); // nothing was cleared

    await h.drainRelay(); // a restarted relay sends everything still pending, including `crashed`
    expect(await pending()).toHaveLength(0);

    const gateway = new SimulatedPaymentGateway(h.config.paymentDeclineAboveCents);
    const outcomes = await h.drainWorker(h.makeWorker({ gateway }));
    expect(outcomes.filter((o) => o === 'paid')).toHaveLength(3);
    // The extra deliveries of `crashed` events are acknowledged without effect.
    // (Two copies in one receive batch race; the loser sees ProcessedEvents or the new status.)
    expect(outcomes.every((o) => o === 'paid' || o === 'duplicate' || o === 'stale')).toBe(true);
    expect(outcomes).toHaveLength(3 + crashed.length);
    expect(gateway.effects).toBe(3);
    for (const id of orderIds) expect((await h.orders.get(id, { consistent: true }))?.status).toBe('PAID');
    expect(await h.readInventory(productId)).toMatchObject({ stock: 3, reserved: 3, available: 0 });
    const processed = (await h.scanAll(h.processedEventsTable)).filter((r) => orderIds.includes(String(r['orderId'])));
    expect(processed).toHaveLength(3);
    expect(await h.queueDepth(h.queueUrl)).toEqual({ visible: 0, inFlight: 0 });
  });
});
