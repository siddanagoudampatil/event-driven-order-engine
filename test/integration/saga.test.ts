/**
 * Integration tests for the payment saga against LocalStack: payment, declines, retries,
 * redelivery and the DLQ.
 */

import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, beforeEach, describe, expect, inject, it } from 'vitest';
import { toEnvelope } from '#src/domain/events';
import { SimulatedPaymentGateway, type ChargeRequest, type PaymentGateway } from '#src/payments/paymentGateway';
import type { SagaRepository } from '#src/repositories/saga';
import { InventoryContentionError } from '#src/errors';
import { OutboxRecordSchema } from '#src/types';
import { Harness, postOrder } from './harness';

/** A product id unique to this run. */
const pid = (name: string) => `${name}-${randomUUID().slice(0, 8)}`;

describe.skipIf(!inject('localstackReachable'))('payment saga worker against LocalStack', () => {
  const h = new Harness('saga');
  let base: string;

  beforeAll(async () => {
    await h.createTables();
    await h.createQueues();
    base = await h.startApp();
  });
  afterAll(() => h.destroy());
  beforeEach(async () => {
    await h.drainRelay();
    await h.purgeQueues();
  });

  /** A fresh simulated provider with the configured decline threshold. */
  const gateway = () => new SimulatedPaymentGateway(h.config.paymentDeclineAboveCents);
  /** The order as GET /orders/:id returns it. */
  const getOrder = async (id: string) => (await fetch(`${base}/orders/${id}`)).json() as Promise<Record<string, unknown>>;
  /** The ProcessedEvents records for one order. */
  const processedFor = async (orderId: string) =>
    (await h.scanAll(h.processedEventsTable)).filter((r) => r['orderId'] === orderId);
  /** The ORDER_CREATED envelope for an order, as the relay would publish it. */
  const envelopeFor = async (orderId: string) => {
    const record = (await h.scanAll(h.tables.outbox)).find(
      (r) => r['orderId'] === orderId && r['eventType'] === 'ORDER_CREATED',
    );
    return JSON.stringify(toEnvelope(OutboxRecordSchema.parse(record)));
  };

  it('end to end: POST -> relay -> worker -> PAID exactly once, stock stays reserved', async () => {
    const p = pid('E2E');
    await h.seed([{ productId: p, stock: 5, priceCents: 1_250 }]);
    const created = await postOrder(base, { customerId: 'cust-e2e', items: [{ productId: p, quantity: 2 }] });
    expect(created.status).toBe(201);
    const orderId = String(created.body['orderId']);

    expect(await h.drainRelay()).toBe(1);
    const gw = gateway();
    const outcomes = await h.drainWorker(h.makeWorker({ gateway: gw }));
    expect(outcomes).toEqual(['paid']);

    const order = await getOrder(orderId);
    expect(order).toMatchObject({ orderId, status: 'PAID', paymentReference: expect.stringMatching(/^sim_/) });
    expect(typeof order['paidAt']).toBe('string');
    expect(gw.calls).toHaveLength(1);
    expect(gw.calls[0]).toMatchObject({ idempotencyKey: `order-${orderId}`, amountCents: 2_500, customerId: 'cust-e2e' });
    expect(await h.readInventory(p)).toMatchObject({ stock: 5, reserved: 2, available: 3 });
    expect(await processedFor(orderId)).toEqual([expect.objectContaining({ outcome: 'PAID' })]);
  });

  it('declined with double delivery: CANCELLED, stock returned exactly once', async () => {
    const a = pid('DECL-A');
    const b = pid('DECL-B');
    await h.seed([
      { productId: a, stock: 5, priceCents: 100 },
      { productId: b, stock: 3, priceCents: 100 },
    ]);
    const created = await postOrder(base, {
      customerId: 'decline-1',
      items: [
        { productId: a, quantity: 2 },
        { productId: b, quantity: 3 },
      ],
    });
    const orderId = String(created.body['orderId']);
    expect(await h.readInventory(b)).toMatchObject({ reserved: 3, available: 0 });

    await h.drainRelay();
    await h.sendRaw(await envelopeFor(orderId)); // the same event delivered a second time
    const outcomes = await h.drainWorker(h.makeWorker({ gateway: gateway() }));
    expect(outcomes.filter((o) => o === 'cancelled')).toHaveLength(1);
    expect(outcomes).toHaveLength(2);

    expect(await getOrder(orderId)).toMatchObject({ status: 'CANCELLED', cancelReason: 'PAYMENT_DECLINED' });
    expect(await h.readInventory(a)).toMatchObject({ stock: 5, reserved: 0, available: 5 });
    expect(await h.readInventory(b)).toMatchObject({ stock: 3, reserved: 0, available: 3 });

    // A third delivery, later and alone, is also a no-op.
    await h.sendRaw(await envelopeFor(orderId));
    expect(await h.drainWorker(h.makeWorker({ gateway: gateway() }))).toEqual(['duplicate']);
    expect(await h.readInventory(a)).toMatchObject({ reserved: 0, available: 5 });
    expect(await processedFor(orderId)).toHaveLength(1);
  });

  it('declines amounts above PAYMENT_DECLINE_ABOVE_CENTS', async () => {
    const p = pid('BIG');
    await h.seed([{ productId: p, stock: 2, priceCents: h.config.paymentDeclineAboveCents }]);
    const created = await postOrder(base, { customerId: 'big-spender', items: [{ productId: p, quantity: 2 }] });
    await h.drainRelay();
    expect(await h.drainWorker(h.makeWorker({ gateway: gateway() }))).toEqual(['cancelled']);
    expect(await getOrder(String(created.body['orderId']))).toMatchObject({
      status: 'CANCELLED',
      cancelReason: 'AMOUNT_LIMIT_EXCEEDED',
    });
    expect(await h.readInventory(p)).toMatchObject({ reserved: 0, available: 2 });
  });

  it('flaky- payment fails on first delivery and succeeds on redelivery, across a worker restart', async () => {
    const p = pid('FLAKY');
    await h.seed([{ productId: p, stock: 1, priceCents: 100 }]);
    const created = await postOrder(base, { customerId: 'flaky-1', items: [{ productId: p, quantity: 1 }] });
    const orderId = String(created.body['orderId']);
    await h.drainRelay();

    const first = gateway();
    expect(await h.makeWorker({ gateway: first }).pollOnce(2)).toEqual(['retry']);
    // Claimed before the charge; the transient failure leaves the outcome unknown, so it stays pending.
    expect((await getOrder(orderId))['status']).toBe('PAYMENT_PENDING');

    // A brand-new worker and gateway (no in-memory state): the receive count drives the retry.
    const second = gateway();
    expect(await h.drainWorker(h.makeWorker({ gateway: second }))).toEqual(['paid']);
    expect(first.calls.map((c) => c.deliveryAttempt)).toEqual([1]);
    expect(second.calls.map((c) => c.deliveryAttempt)).toEqual([2]);
    expect((await getOrder(orderId))['status']).toBe('PAID');
  });

  it('payment succeeds but the saga write does not commit: redelivery reuses the key -> one payment, one transition', async () => {
    const p = pid('NOCOMMIT');
    await h.seed([{ productId: p, stock: 1, priceCents: 100 }]);
    const created = await postOrder(base, { customerId: 'cust-nocommit', items: [{ productId: p, quantity: 1 }] });
    const orderId = String(created.body['orderId']);
    await h.drainRelay();

    // One provider for both attempts, as in reality: it is the provider that remembers the key.
    const provider = gateway();
    const charges: ChargeRequest[] = [];
    const spy: PaymentGateway = { charge: (r) => (charges.push(r), provider.charge(r)) };
    let failNext = true;
    const saga: SagaRepository = {
      getProcessed: (id) => h.saga.getProcessed(id),
      apply: async (step) => {
        if (failNext) {
          failNext = false;
          throw new InventoryContentionError([p], 'simulated: retry budget exhausted, nothing written');
        }
        return h.saga.apply(step);
      },
    };
    const worker = h.makeWorker({ gateway: spy, saga, settings: { visibilityTimeoutSeconds: 1 } });
    const outcomes = await h.drainWorker(worker, { emptyPolls: 4 });
    expect(outcomes).toEqual(['failed', 'paid']);

    expect(charges).toHaveLength(2);
    expect(charges[0]?.idempotencyKey).toBe(`order-${orderId}`);
    expect(charges[1]?.idempotencyKey).toBe(charges[0]?.idempotencyKey);
    expect(provider.effects).toBe(1);
    const order = await getOrder(orderId);
    expect(order).toMatchObject({ status: 'PAID' });
    const replayed = await provider.charge({ ...charges[0]!, deliveryAttempt: 9 });
    expect(replayed).toEqual({ status: 'approved', reference: order['paymentReference'] });
    expect(await processedFor(orderId)).toHaveLength(1);
    expect(await h.readInventory(p)).toMatchObject({ reserved: 1, available: 0 });
  });

  it('poison messages reach the DLQ after 5 receives; redrive changes no order state or stock', async () => {
    const p = pid('POISON');
    await h.seed([{ productId: p, stock: 2, priceCents: 100 }]);
    const created = await postOrder(base, { customerId: 'cust-poison', items: [{ productId: p, quantity: 1 }] });
    const orderId = String(created.body['orderId']);
    const envelope = JSON.parse(await envelopeFor(orderId)) as Record<string, unknown>;

    await h.sendRaw('{not json');
    await h.sendRaw(JSON.stringify({ ...envelope, eventId: randomUUID(), eventType: 'ORDER_SHIPPED' }));
    await h.sendRaw(JSON.stringify({ ...envelope, eventId: randomUUID(), schemaVersion: 2 }));

    const worker = h.makeWorker({ gateway: gateway(), settings: { visibilityTimeoutSeconds: 1 } });
    const deadline = Date.now() + 45_000;
    const outcomes: string[] = [];
    while ((await h.queueDepth(h.dlqUrl)).visible < 3 && Date.now() < deadline) {
      outcomes.push(...(await worker.pollOnce(1)));
    }
    expect(outcomes.every((o) => o === 'invalid')).toBe(true);
    expect(outcomes).toHaveLength(15); // 3 messages x maxReceiveCount (5)

    const dead = await h.peekAll(h.dlqUrl);
    expect(dead).toHaveLength(3);
    expect(await h.queueDepth(h.queueUrl)).toEqual({ visible: 0, inFlight: 0 });
    expect((await getOrder(orderId))['status']).toBe('INVENTORY_RESERVED');
    expect(await h.readInventory(p)).toMatchObject({ reserved: 1, available: 1 });
    expect(await processedFor(orderId)).toHaveLength(0);
  });
  it('an oversized event payload takes the same DLQ path without per-item validation', async () => {
    const p = pid('OVERSIZE');
    await h.seed([{ productId: p, stock: 1, priceCents: 100 }]);
    const created = await postOrder(base, { customerId: 'cust-oversize', items: [{ productId: p, quantity: 1 }] });
    const orderId = String(created.body['orderId']);
    const envelope = JSON.parse(await envelopeFor(orderId)) as { payload: Record<string, unknown> };
    const body = JSON.stringify({ ...envelope, eventId: randomUUID(), payload: { ...envelope.payload, items: Array.from({ length: 80_000 }, () => ({})) } });
    expect(body.length).toBeLessThan(256 * 1024);
    await h.sendRaw(body);

    const worker = h.makeWorker({ gateway: gateway(), settings: { visibilityTimeoutSeconds: 1 } });
    const deadline = Date.now() + 30_000;
    const outcomes: string[] = [];
    while ((await h.queueDepth(h.dlqUrl)).visible < 1 && Date.now() < deadline) {
      outcomes.push(...(await worker.pollOnce(1)));
    }
    expect(outcomes).toEqual(['invalid', 'invalid', 'invalid', 'invalid', 'invalid']);
    expect(await h.queueDepth(h.dlqUrl)).toMatchObject({ visible: 1 });
    expect((await getOrder(orderId))['status']).toBe('INVENTORY_RESERVED');
    expect(await h.readInventory(p)).toMatchObject({ reserved: 1, available: 0 });
  });
});
