import { randomUUID } from 'node:crypto';
import type { Message } from '@aws-sdk/client-sqs';
import { PutCommand } from '@aws-sdk/lib-dynamodb';
import { afterAll, beforeAll, beforeEach, describe, expect, inject, it } from 'vitest';
import { toEnvelope } from '#src/domain/events';
import { InventoryContentionError } from '#src/errors';
import { createLogger, type Logger } from '#src/logger';
import { DynamoPaymentAttemptStore } from '#src/payments/paymentAttemptStore';
import { SimulatedPaymentGateway, type ChargeRequest, type PaymentGateway } from '#src/payments/paymentGateway';
import { DynamoCandidateSource, Reconciler } from '#src/reconciler/reconciler';
import type { ReconciliationWriter } from '#src/repositories/orderTransitions';
import type { SagaRepository } from '#src/repositories/saga';
import { OutboxRecordSchema, type OrderRecord } from '#src/types';
import { backfillReservationDeadlines } from '#scripts/backfillReservationDeadlines';
import { Harness, postOrder } from './harness';

/**
 * Reservation timeouts and reconciliation against LocalStack. RESERVATION_TIMEOUT_MS=2000 comes
 * from the environment (parsed like process.env). The worker, reconciler and provider clocks are
 * injected, so no test sleeps until a deadline: each sets the clock to exactly the boundary it tests.
 * The worker and reconciler use separate provider instances over the same DynamoDB attempt table,
 * as the two processes do.
 */

/** A product id unique to this run. */
const pid = (name: string) => `${name}-${randomUUID().slice(0, 8)}`;
/** The Date `deltaMs` after `iso`. */
const at = (iso: string, deltaMs = 0) => new Date(new Date(iso).getTime() + deltaMs);

/** A gate a test opens: `wait` records that it was reached, then blocks until `open`. */
function barrier() {
  let reached!: () => void;
  let open!: () => void;
  const atBarrier = new Promise<void>((r) => (reached = r));
  const gate = new Promise<void>((r) => (open = r));
  return {
    atBarrier,
    open: () => open(),
    wait: async () => {
      reached();
      await gate;
    },
  };
}

describe.skipIf(!inject('localstackReachable'))('reservation timeouts and reconciliation (LocalStack)', () => {
  const h = new Harness('recon', { RESERVATION_TIMEOUT_MS: '2000' });
  let base: string;
  /** The payment attempt store over this harness's PaymentAttempts table. */
  const store = () => new DynamoPaymentAttemptStore(h.clients.doc, h.paymentAttemptsTable);
  /** A provider over the shared attempt table, with its own clock. */
  const provider = (options: { now?: () => Date; beforeFinalize?: (r: ChargeRequest) => Promise<void> } = {}) =>
    new SimulatedPaymentGateway(h.config.paymentDeclineAboveCents, {
      store: store(),
      attemptWindowMs: h.config.paymentAttemptWindowMs,
      ...options,
    });
  /**
   * A Reconciler over this harness's ReconcileByDeadline index and transitions, with its own clock
   * and provider.
   */
  const reconciler = (now: () => Date, gateway = provider()) =>
    new Reconciler({
      candidates: new DynamoCandidateSource(h.clients.doc, h.ordersTable),
      orders: h.orders,
      writer: h.transitions,
      gateway,
      shards: h.config.reconciliation.shards,
      batchSize: 100,
      recheckDelayMs: h.config.paymentAttemptWindowMs,
      log: createLogger('silent'),
      now,
    });
  /** Strongly consistent read of the stored order, reconciliation fields included. */
  const record = async (orderId: string): Promise<OrderRecord> => {
    const r = await h.orders.getRecord(orderId, { consistent: true });
    if (r === undefined) throw new Error(`order ${orderId} missing`);
    return r;
  };
  /** The ORDER_CREATED envelope for an order, as the relay would publish it. */
  const envelopeFor = async (orderId: string) => {
    const r = (await h.scanAll(h.tables.outbox)).find((o) => o['orderId'] === orderId && o['eventType'] === 'ORDER_CREATED');
    return JSON.stringify(toEnvelope(OutboxRecordSchema.parse(r)));
  };
  /** A delivery handled directly (no SQS timing). Its ack fails harmlessly on the fake handle. */
  const delivery = (body: string, receiveCount = 1): Message => ({
    MessageId: randomUUID(),
    ReceiptHandle: 'not-a-real-receipt-handle',
    Body: body,
    Attributes: { ApproximateReceiveCount: String(receiveCount) },
  });
  /** The ORDER_CANCELLED outbox records for one order. */
  const cancelledEvents = async (orderId: string) =>
    (await h.scanAll(h.tables.outbox)).filter((r) => r['orderId'] === orderId && r['eventType'] === 'ORDER_CANCELLED');
  /** Creates an order through the API, asserts 201 and returns its id. */
  const create = async (productId: string, customerId = 'cust', quantity = 1) => {
    const res = await postOrder(base, { customerId, items: [{ productId, quantity }] });
    expect(res.status).toBe(201);
    return String(res.body['orderId']);
  };

  beforeAll(async () => {
    await h.createTables();
    await h.createQueues({ visibilityTimeoutSeconds: 1 });
    base = await h.startApp();
  });
  afterAll(() => h.destroy());
  beforeEach(async () => {
    await h.drainRelay();
    await h.purgeQueues();
  });

  it('the timeout comes from RESERVATION_TIMEOUT_MS: deadline = createdAt + 2 s', async () => {
    const p = pid('DEADLINE');
    await h.seed([{ productId: p, stock: 1, priceCents: 100 }]);
    const r = await record(await create(p));
    expect(h.config.reconciliation.reservationTimeoutMs).toBe(2_000);
    expect(r.reservationExpiresAt).toBe(at(r.createdAt, 2_000).toISOString());
    expect(r.reconcileAt).toBe(r.reservationExpiresAt);
    expect(r.reconcileShard).toMatch(/^R#\d+$/);
    // Leave no live order behind for later tests in this file.
    expect(await reconciler(() => at(r.reservationExpiresAt as string)).runOnce()).toMatchObject({ expiredCancelled: 1 });
  });

  it('expired reservation: the event dead-letters, then the reconciler cancels and releases stock', async () => {
    const p = pid('DLQ');
    await h.seed([{ productId: p, stock: 3, priceCents: 100 }]);
    const orderId = await create(p, 'cust-dlq', 2);
    expect(await h.drainRelay()).toBe(1);

    // The worker can never read the order, so the message is never claimed and dead-letters.
    const broken = h.makeWorker({
      orders: { get: async () => Promise.reject(new Error('simulated: order reads failing')) },
      settings: { visibilityTimeoutSeconds: 1 },
    });
    const deadline = Date.now() + 45_000;
    while ((await h.queueDepth(h.dlqUrl)).visible < 1 && Date.now() < deadline) await broken.pollOnce(1);

    // Checkpoint: the failure really happened, before any clock moves.
    expect(await h.queueDepth(h.dlqUrl)).toMatchObject({ visible: 1 });
    expect(await h.queueDepth(h.queueUrl)).toEqual({ visible: 0, inFlight: 0 });
    const before = await record(orderId);
    expect(before.status).toBe('INVENTORY_RESERVED');
    expect(await h.readInventory(p)).toMatchObject({ stock: 3, reserved: 2, available: 1 });

    const expiresAt = before.reservationExpiresAt as string;
    // 1 ms before the deadline: not a candidate, nothing changes.
    expect(await reconciler(() => at(expiresAt, -1)).runOnce()).toMatchObject({ expiredCancelled: 0 });
    expect((await record(orderId)).status).toBe('INVENTORY_RESERVED');

    // At the deadline: cancelled with RESERVATION_EXPIRED, stock back to its starting values.
    expect(await reconciler(() => at(expiresAt)).runOnce()).toMatchObject({ expiredCancelled: 1, errors: 0 });
    const after = await record(orderId);
    expect(after).toMatchObject({ status: 'CANCELLED', cancelReason: 'RESERVATION_EXPIRED' });
    expect(after.reconcileShard).toBeUndefined();
    expect(after.reconcileAt).toBeUndefined();
    expect(await h.readInventory(p)).toMatchObject({ stock: 3, reserved: 0, available: 3 });

    // One ORDER_CANCELLED event, published to the lifecycle queue, not the payment queue.
    expect(await cancelledEvents(orderId)).toHaveLength(1);
    expect(await h.drainRelay()).toBe(1);
    const lifecycle = await h.peekAll(h.lifecycleQueueUrl);
    expect(lifecycle.map((m) => JSON.parse(m.Body ?? '{}') as Record<string, unknown>)).toEqual([
      expect.objectContaining({
        eventType: 'ORDER_CANCELLED',
        orderId,
        payload: expect.objectContaining({ cancelReason: 'RESERVATION_EXPIRED', releasedItems: [{ productId: p, quantity: 2 }] }),
      }),
    ]);
    expect(await h.queueDepth(h.queueUrl)).toEqual({ visible: 0, inFlight: 0 });
  });

  it('race, worker first: a claimed order is not cancelled by the reservation deadline', async () => {
    const p = pid('WFIRST');
    await h.seed([{ productId: p, stock: 1, priceCents: 100 }]);
    const orderId = await create(p);
    const expiresAt = (await record(orderId)).reservationExpiresAt as string;
    const gate = barrier();
    const worker = h.makeWorker({ gateway: provider({ beforeFinalize: gate.wait }), now: () => at(expiresAt, -1) });
    const handled = worker.handle(delivery(await envelopeFor(orderId)));
    await gate.atBarrier; // claimed (PAYMENT_PENDING), provider attempt IN_FLIGHT, not finalized

    const m = await reconciler(() => at(expiresAt, 1_000)).runOnce();
    expect(m).toMatchObject({ expiredCancelled: 0, paymentCancelled: 0, paymentPaid: 0 });
    expect((await record(orderId)).status).toBe('PAYMENT_PENDING');
    expect(await h.readInventory(p)).toMatchObject({ reserved: 1, available: 0 });

    gate.open();
    expect(await handled).toBe('paid');
    expect((await record(orderId)).status).toBe('PAID');
    expect(await h.readInventory(p)).toMatchObject({ stock: 1, reserved: 1, available: 0 });
    expect(await cancelledEvents(orderId)).toHaveLength(0);
  });

  it('race, reconciler first: the late worker message is acked without charging or changing state', async () => {
    const p = pid('RFIRST');
    await h.seed([{ productId: p, stock: 2, priceCents: 100 }]);
    const orderId = await create(p);
    const expiresAt = (await record(orderId)).reservationExpiresAt as string;
    expect(await reconciler(() => at(expiresAt)).runOnce()).toMatchObject({ expiredCancelled: 1 });
    const cancelled = await record(orderId);
    const inventory = await h.readInventory(p);
    expect(inventory).toMatchObject({ reserved: 0, available: 2 });

    // The worker still believes the reservation is live (its clock is before the deadline).
    const gw = provider();
    const outcome = await h.makeWorker({ gateway: gw, now: () => at(expiresAt, -1) }).handle(delivery(await envelopeFor(orderId)));
    expect(outcome).toBe('stale');
    expect(gw.calls).toHaveLength(0);
    expect(await record(orderId)).toEqual(cancelled);
    expect(await h.readInventory(p)).toEqual(inventory);
    expect(await gw.lookup(`order-${orderId}`)).toEqual({ status: 'not_found' });
  });

  it('a worker whose clock is past the deadline cancels the reservation itself, exactly once', async () => {
    const p = pid('WEXPIRE');
    await h.seed([{ productId: p, stock: 1, priceCents: 100 }]);
    const orderId = await create(p);
    const expiresAt = (await record(orderId)).reservationExpiresAt as string;
    const gw = provider();
    expect(await h.makeWorker({ gateway: gw, now: () => at(expiresAt) }).handle(delivery(await envelopeFor(orderId)))).toBe(
      'expired',
    );
    expect(gw.calls).toHaveLength(0);
    expect(await record(orderId)).toMatchObject({ status: 'CANCELLED', cancelReason: 'RESERVATION_EXPIRED' });
    expect(await reconciler(() => at(expiresAt, 60_000)).runOnce()).toMatchObject({ expiredCancelled: 0 });
    expect(await h.readInventory(p)).toMatchObject({ stock: 1, reserved: 0, available: 1 });
    expect(await cancelledEvents(orderId)).toHaveLength(1);
  });

  it('redelivery for a PAYMENT_PENDING order resumes with the original payment key', async () => {
    const p = pid('RESUME');
    await h.seed([{ productId: p, stock: 1, priceCents: 100 }]);
    const orderId = await create(p);
    // An earlier delivery claimed the order and stopped before calling the provider.
    const order = await h.orders.get(orderId, { consistent: true });
    expect(await h.transitions.claim(order!, new Date().toISOString())).toBe('applied');

    const gw = provider();
    expect(await h.makeWorker({ gateway: gw }).handle(delivery(await envelopeFor(orderId), 3))).toBe('paid');
    expect(gw.calls).toEqual([expect.objectContaining({ idempotencyKey: `order-${orderId}`, deliveryAttempt: 3 })]);
    expect(gw.effects).toBe(1);
    expect((await record(orderId)).status).toBe('PAID');
  });

  it('crash after IN_FLIGHT: a fresh attempt is left alone; a stale one is voided and cancelled', async () => {
    const p = pid('CRASH');
    await h.seed([{ productId: p, stock: 1, priceCents: 100 }]);
    const orderId = await create(p);
    let providerNow = new Date();
    const crashing = provider({
      now: () => providerNow,
      beforeFinalize: () => Promise.reject(new Error('simulated worker crash before the provider finalized')),
    });
    expect(await h.makeWorker({ gateway: crashing }).handle(delivery(await envelopeFor(orderId)))).toBe('failed');
    const pending = await record(orderId);
    expect(pending.status).toBe('PAYMENT_PENDING');
    const key = `order-${orderId}`;
    const startedAt = (await store().get(key))?.startedAt as string;
    expect((await store().get(key))?.state).toBe('IN_FLIGHT');

    // Payment check due, but the provider says the attempt is still active: rescheduled, untouched.
    const checkAt = pending.reconcileAt as string;
    providerNow = at(startedAt, 30_000);
    const fresh = await reconciler(() => at(checkAt), provider({ now: () => providerNow })).runOnce();
    expect(fresh).toMatchObject({ skippedInFlight: 1, paymentCancelled: 0 });
    const rescheduled = await record(orderId);
    expect(rescheduled.status).toBe('PAYMENT_PENDING');
    expect(rescheduled.reconcileAt).toBe(at(checkAt, h.config.paymentAttemptWindowMs).toISOString());
    expect(await h.readInventory(p)).toMatchObject({ reserved: 1, available: 0 });

    // Past the provider's attempt window: the provider voids it, then the order is cancelled.
    providerNow = at(startedAt, h.config.paymentAttemptWindowMs);
    const stale = await reconciler(() => at(rescheduled.reconcileAt as string), provider({ now: () => providerNow })).runOnce();
    expect(stale).toMatchObject({ paymentCancelled: 1 });
    expect(await record(orderId)).toMatchObject({ status: 'CANCELLED', cancelReason: 'PAYMENT_VOIDED' });
    expect((await store().get(key))?.state).toBe('VOIDED');
    expect(await h.readInventory(p)).toMatchObject({ stock: 1, reserved: 0, available: 1 });
    expect(await cancelledEvents(orderId)).toHaveLength(1);
  });

  it('a paused worker that resumes after the void can neither charge nor release stock again', async () => {
    const p = pid('PAUSED');
    await h.seed([{ productId: p, stock: 1, priceCents: 100 }]);
    const orderId = await create(p);
    let providerNow = new Date();
    const gate = barrier();
    const pausedProvider = provider({ now: () => providerNow, beforeFinalize: gate.wait });
    const handled = h.makeWorker({ gateway: pausedProvider }).handle(delivery(await envelopeFor(orderId)));
    await gate.atBarrier;
    const key = `order-${orderId}`;
    const startedAt = (await store().get(key))?.startedAt as string;
    const checkAt = (await record(orderId)).reconcileAt as string;

    providerNow = at(startedAt, 1_000);
    expect(await reconciler(() => at(checkAt), provider({ now: () => providerNow })).runOnce()).toMatchObject({
      skippedInFlight: 1,
    });
    expect(await h.readInventory(p)).toMatchObject({ reserved: 1, available: 0 });

    providerNow = at(startedAt, h.config.paymentAttemptWindowMs);
    const later = (await record(orderId)).reconcileAt as string;
    expect(await reconciler(() => at(later), provider({ now: () => providerNow })).runOnce()).toMatchObject({
      paymentCancelled: 1,
    });
    const cancelled = await record(orderId);
    expect(cancelled).toMatchObject({ status: 'CANCELLED', cancelReason: 'PAYMENT_VOIDED' });
    expect(await h.readInventory(p)).toMatchObject({ reserved: 0, available: 1 });

    gate.open();
    expect(await handled).toBe('stale');
    expect(pausedProvider.effects).toBe(0); // nothing was charged
    expect((await store().get(key))?.state).toBe('VOIDED');
    expect(await record(orderId)).toEqual(cancelled);
    expect(await h.readInventory(p)).toMatchObject({ stock: 1, reserved: 0, available: 1 });
    expect(await cancelledEvents(orderId)).toHaveLength(1);
  });

  it('a worker paused before calling the provider: the reconciler does not release stock early', async () => {
    const p = pid('PREPAY');
    await h.seed([{ productId: p, stock: 1, priceCents: 100 }]);
    const orderId = await create(p);
    const expiresAt = (await record(orderId)).reservationExpiresAt as string;
    const gate = barrier();
    const real = provider();
    const slow: PaymentGateway = { charge: async (r) => (await gate.wait(), real.charge(r)) };
    const handled = h.makeWorker({ gateway: slow }).handle(delivery(await envelopeFor(orderId)));
    await gate.atBarrier;

    expect(await real.lookup(`order-${orderId}`)).toEqual({ status: 'not_found' });
    // Reservation deadline passed, payment check not yet due: nothing happens.
    const m = await reconciler(() => at(expiresAt, 60_000)).runOnce();
    expect(m).toMatchObject({ expiredCancelled: 0, paymentCancelled: 0, paymentPaid: 0 });
    expect(await h.readInventory(p)).toMatchObject({ reserved: 1, available: 0 });

    gate.open();
    expect(await handled).toBe('paid');
    expect((await record(orderId)).status).toBe('PAID');
    expect(await h.readInventory(p)).toMatchObject({ reserved: 1, available: 0 });
  });

  it('stuck PAYMENT_PENDING resolves to the provider outcome: approved, declined, or never attempted', async () => {
    const p = pid('STUCK');
    await h.seed([{ productId: p, stock: 3, priceCents: 100 }]);
    const approvedId = await create(p, 'cust-stuck');
    const declinedId = await create(p, 'decline-stuck');
    const neverId = await create(p, 'cust-never');

    // Charged, but the outcome write never commits (approved and declined).
    const failingSaga: SagaRepository = {
      getProcessed: (id) => h.saga.getProcessed(id),
      apply: async () => {
        throw new InventoryContentionError([p], 'simulated: saga write not committed');
      },
    };
    const workerProvider = provider();
    for (const id of [approvedId, declinedId]) {
      expect(await h.makeWorker({ gateway: workerProvider, saga: failingSaga }).handle(delivery(await envelopeFor(id)))).toBe(
        'failed',
      );
    }
    // Claimed, then the worker died before calling the provider.
    const never = await h.orders.get(neverId, { consistent: true });
    expect(await h.transitions.claim(never!, new Date().toISOString())).toBe('applied');

    const checkAt = (
      await Promise.all([approvedId, declinedId, neverId].map(async (id) => (await record(id)).reconcileAt as string))
    ).sort()[2] as string;
    const m = await reconciler(() => at(checkAt)).runOnce();
    expect(m).toMatchObject({ paymentPaid: 1, paymentCancelled: 2, errors: 0, unresolved: 0 });

    const reference = ((await provider().lookup(`order-${approvedId}`)) as { reference: string }).reference;
    expect(await record(approvedId)).toMatchObject({ status: 'PAID', paymentReference: reference });
    expect(await record(declinedId)).toMatchObject({ status: 'CANCELLED', cancelReason: 'PAYMENT_DECLINED' });
    expect(await record(neverId)).toMatchObject({ status: 'CANCELLED', cancelReason: 'PAYMENT_VOIDED' });
    expect(await h.readInventory(p)).toMatchObject({ stock: 3, reserved: 1, available: 2 });

    // Redeliveries change nothing and charge nothing new.
    for (const id of [approvedId, declinedId, neverId]) {
      expect(await h.makeWorker({ gateway: workerProvider }).handle(delivery(await envelopeFor(id), 2))).toBe('stale');
    }
    expect(workerProvider.effects).toBe(2);
    expect(await h.readInventory(p)).toMatchObject({ stock: 3, reserved: 1, available: 2 });
  });

  it('100 orders near expiry, worker and reconciler concurrently: each ends PAID or CANCELLED, stock released once', async () => {
    const p = pid('RACE');
    const N = 100;
    await h.seed([{ productId: p, stock: N, priceCents: 100 }]);
    const ids: string[] = [];
    for (let i = 0; i < N; i += 20) {
      ids.push(
        ...(await Promise.all(
          Array.from({ length: 20 }, (_, j) => create(p, (i + j) % 4 === 0 ? `decline-${i + j}` : `cust-${i + j}`)),
        )),
      );
    }
    expect(await h.drainRelay()).toBe(N);
    const deadlines = (await Promise.all(ids.map(async (id) => (await record(id)).reservationExpiresAt as string))).sort();
    // The worker sees every reservation as live; the reconciler sees every one as expired.
    const workerNow = at(deadlines[0] as string, -1);
    const reconcilerNow = at(deadlines[N - 1] as string, 1);

    const gw = provider();
    const worker = h.makeWorker({ gateway: gw, now: () => workerNow, settings: { visibilityTimeoutSeconds: 5 } });
    const rec = reconciler(() => reconcilerNow);
    const passes: Array<Awaited<ReturnType<Reconciler['runOnce']>>> = [];
    const [outcomes] = await Promise.all([
      h.drainWorker(worker, { timeoutMs: 60_000 }),
      (async () => {
        for (let i = 0; i < 5; i++) passes.push(await rec.runOnce());
      })(),
    ]);

    const orders = await Promise.all(ids.map(record));
    const paid = orders.filter((o) => o.status === 'PAID');
    const cancelled = orders.filter((o) => o.status === 'CANCELLED');
    const reasons: Record<string, number> = {};
    for (const o of cancelled) reasons[o.cancelReason ?? '?'] = (reasons[o.cancelReason ?? '?'] ?? 0) + 1;
    const workerCounts: Record<string, number> = {};
    for (const o of outcomes) workerCounts[o] = (workerCounts[o] ?? 0) + 1;
    const expiredByReconciler = passes.reduce((s, m) => s + m.expiredCancelled, 0);
    const races = passes.reduce((s, m) => s + m.skippedRace, 0);
    const inventory = await h.readInventory(p);
    console.log(
      `\nReconcile race: ${N} orders -> PAID ${paid.length}, CANCELLED ${cancelled.length} ${JSON.stringify(reasons)}; ` +
        `worker outcomes ${JSON.stringify(workerCounts)}; reconciler expired ${expiredByReconciler}, skippedRace ${races}; ` +
        `final stock=${inventory?.stock} reserved=${inventory?.reserved} available=${inventory?.available}`,
    );

    expect(paid.length + cancelled.length).toBe(N);
    expect(inventory).toMatchObject({ stock: N, reserved: paid.length, available: cancelled.length });
    // One ORDER_CANCELLED per cancelled order, none for paid ones.
    const events = (await h.scanAll(h.tables.outbox)).filter((r) => r['eventType'] === 'ORDER_CANCELLED' && ids.includes(String(r['orderId'])));
    expect(events.map((e) => e['orderId']).sort()).toEqual(cancelled.map((o) => o.orderId).sort());
    // No approved charge for a cancelled order; every paid order has one.
    const attempts = (await h.scanAll(h.paymentAttemptsTable)).filter((a) =>
      ids.includes(String(a['idempotencyKey']).replace(/^order-/, '')),
    );
    const approved = new Set(attempts.filter((a) => a['state'] === 'APPROVED').map((a) => String(a['idempotencyKey'])));
    for (const o of cancelled) expect(approved.has(`order-${o.orderId}`)).toBe(false);
    for (const o of paid) expect(approved.has(`order-${o.orderId}`)).toBe(true);
    expect(attempts.filter((a) => a['state'] === 'IN_FLIGHT')).toHaveLength(0);

    // Running the reconciler again over the same data changes nothing.
    /** Every order, the product's counters and the outbox size, to compare before and after more passes. */
    const snapshot = async () => ({
      orders: (await Promise.all(ids.map(record))).map((o) => JSON.stringify(o)).sort(),
      inventory: await h.readInventory(p),
      outbox: (await h.scanAll(h.tables.outbox)).length,
    });
    const before = await snapshot();
    for (let i = 0; i < 2; i++) {
      expect(await reconciler(() => at(reconcilerNow.toISOString(), 3_600_000)).runOnce()).toMatchObject({
        expiredCancelled: 0,
        paymentPaid: 0,
        paymentCancelled: 0,
        errors: 0,
      });
    }
    expect(await snapshot()).toEqual(before);
  });

  it('backfill gives a legacy reserved order a deadline; the reconciler then cancels it', async () => {
    const p = pid('LEGACY');
    await h.putRawInventory({ productId: p, stock: 1, reserved: 1, available: 0, priceCents: 100, updatedAt: '2026-01-01T00:00:00.000Z' });
    const orderId = randomUUID();
    const createdAt = new Date(Date.now() - 3_600_000).toISOString();
    await h.clients.doc.send(
      new PutCommand({
        TableName: h.ordersTable,
        Item: {
          orderId,
          customerId: 'legacy',
          items: [{ productId: p, quantity: 1, unitPriceCents: 100 }],
          totalAmountCents: 100,
          status: 'INVENTORY_RESERVED',
          createdAt,
          updatedAt: createdAt,
        },
      }),
    );
    const settings = h.config.reconciliation;
    const dry = await backfillReservationDeadlines(h.clients.doc, h.ordersTable, settings, { dryRun: true });
    expect(dry).toMatchObject({ matched: 1, updated: 0 });
    expect((await record(orderId)).reconcileShard).toBeUndefined();

    expect(await backfillReservationDeadlines(h.clients.doc, h.ordersTable, settings)).toEqual({ matched: 1, updated: 1, skipped: 0 });
    expect(await backfillReservationDeadlines(h.clients.doc, h.ordersTable, settings)).toEqual({ matched: 0, updated: 0, skipped: 0 });
    expect((await record(orderId)).reservationExpiresAt).toBe(at(createdAt, settings.reservationTimeoutMs).toISOString());

    expect(await reconciler(() => new Date()).runOnce()).toMatchObject({ expiredCancelled: 1 });
    expect(await record(orderId)).toMatchObject({ status: 'CANCELLED', cancelReason: 'RESERVATION_EXPIRED' });
    expect(await h.readInventory(p)).toMatchObject({ stock: 1, reserved: 0, available: 1 });
  });

  it('a full page of orders that keep failing does not block newer due orders in the same shard', async () => {
    const p = pid('STUCKPAGE');
    const FAILING = 30; // more than one page of 25
    const NEWER = 4;
    const total = FAILING + NEWER;
    await h.putRawInventory({ productId: p, stock: total, reserved: total, available: 0, priceCents: 100, updatedAt: '2001-01-01T00:00:00.000Z' });
    /**
     * Order `n`'s deadline, `n` seconds into 2001. With the clock below only these orders are due, all
     * in shard R#0, oldest first: every failing order sorts before every newer one.
     */
    const deadline = (n: number) => at('2001-01-01T00:00:00.000Z', n * 1_000).toISOString();
    /** Writes order `n` directly as an INVENTORY_RESERVED order in shard R#0, due at deadline(n). */
    const put = async (n: number) => {
      const orderId = randomUUID();
      const createdAt = at(deadline(n), -2_000).toISOString();
      await h.clients.doc.send(
        new PutCommand({
          TableName: h.ordersTable,
          Item: {
            orderId,
            customerId: 'stuck-page',
            items: [{ productId: p, quantity: 1, unitPriceCents: 100 }],
            totalAmountCents: 100,
            status: 'INVENTORY_RESERVED',
            createdAt,
            updatedAt: createdAt,
            reservationExpiresAt: deadline(n),
            reconcileShard: 'R#0',
            reconcileAt: deadline(n),
          },
        }),
      );
      return orderId;
    };
    const failing = await Promise.all(Array.from({ length: FAILING }, (_, i) => put(i + 1)));
    const newer = await Promise.all(Array.from({ length: NEWER }, (_, i) => put(100 + i)));
    const failingSet = new Set<string>(failing);
    /** The reconciler's clock: after every deadline above. */
    const now = () => at('2001-01-01T01:00:00.000Z');
    /** A Reconciler over shard R#0 only, 25 candidates per pass, with an optional writer, wait and logger. */
    const shardR0 = (
      writer: ReconciliationWriter = h.transitions,
      options: { wait?: (ms: number) => Promise<void>; log?: Logger } = {},
    ) =>
      new Reconciler({
        candidates: new DynamoCandidateSource(h.clients.doc, h.ordersTable),
        orders: h.orders,
        writer,
        gateway: provider(),
        shards: 1,
        batchSize: 25,
        recheckDelayMs: h.config.paymentAttemptWindowMs,
        log: options.log ?? createLogger('silent'),
        now,
        ...(options.wait === undefined ? {} : { wait: options.wait }),
      });

    // Every write for the old orders fails; the newer ones go through the real transitions.
    const flaky: ReconciliationWriter = {
      cancelExpired: (order, nowIso) =>
        failingSet.has(order.orderId)
          ? Promise.reject(new Error('simulated: this order keeps failing'))
          : h.transitions.cancelExpired(order, nowIso),
      resolvePayment: h.transitions.resolvePayment.bind(h.transitions),
      reschedule: h.transitions.reschedule.bind(h.transitions),
    };
    const ticks: Array<Record<string, unknown>> = [];
    const events: string[] = [];
    const log = createLogger('silent');
    log.info = ((obj: Record<string, unknown>, msg?: string) => {
      if (msg === 'reconcile tick') (events.push('pass'), ticks.push(obj));
    }) as Logger['info'];
    const rec = shardR0(flaky, {
      log,
      wait: async (ms) => {
        events.push(`wait ${ms}`);
        if (events.filter((e) => e.startsWith('wait')).length === 3) rec.stop();
      },
    });
    await rec.run(250);

    expect(events).toEqual(['pass', 'wait 250', 'pass', 'wait 250', 'pass', 'wait 250']);
    // Pass 1: the oldest page, all failing. Pass 2: after it, the remaining failures and the newer
    // orders. Pass 3: back to the oldest page.
    expect(ticks.map((t) => [t['candidates'], t['errors'], t['expiredCancelled']])).toEqual([
      [25, 25, 0],
      [FAILING - 25 + NEWER, FAILING - 25, NEWER],
      [25, 25, 0],
    ]);
    for (const id of newer) expect(await record(id)).toMatchObject({ status: 'CANCELLED', cancelReason: 'RESERVATION_EXPIRED' });
    for (const id of failing) expect((await record(id)).status).toBe('INVENTORY_RESERVED');
    expect(await h.readInventory(p)).toMatchObject({ stock: total, reserved: FAILING, available: NEWER });

    // Once the failure clears, later passes cancel the rest; no live order is left for other tests.
    const healthy = shardR0();
    expect(await healthy.runOnce()).toMatchObject({ expiredCancelled: 25, errors: 0 });
    expect(await healthy.runOnce()).toMatchObject({ expiredCancelled: FAILING - 25, errors: 0 });
    expect(await h.readInventory(p)).toMatchObject({ stock: total, reserved: 0, available: total });
  });
});
