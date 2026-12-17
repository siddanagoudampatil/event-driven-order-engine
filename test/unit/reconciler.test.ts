/**
 * Unit tests for the Reconciler's decisions, its progress past failing pages and its wait between
 * passes.
 */

import { afterEach, describe, expect, it, vi } from 'vitest';
import { createLogger } from '#src/logger';
import type { PaymentLookup, PaymentRecoveryGateway, VoidResult } from '#src/payments/paymentGateway';
import { Reconciler, type CandidateCursor, type CandidateSource } from '#src/reconciler/reconciler';
import type { PaymentResolution, ReconciliationWriter, TransitionResult } from '#src/repositories/orderTransitions';
import type { OrderRecord } from '#src/types';

const NOW = new Date('2026-01-01T01:00:00.000Z');
const PAST = '2026-01-01T00:15:00.000Z';
const FUTURE = '2026-01-01T02:00:00.000Z';
const ID = '11111111-1111-4111-8111-000000000001';

/**
 * A stored INVENTORY_RESERVED order whose deadline and check time have passed; `fields` replaces
 * any field.
 */
const record = (fields: Partial<OrderRecord>): OrderRecord => ({
  orderId: ID,
  customerId: 'c',
  items: [{ productId: 'P', quantity: 1, unitPriceCents: 100 }],
  totalAmountCents: 100,
  status: 'INVENTORY_RESERVED',
  createdAt: '2026-01-01T00:00:00.000Z',
  updatedAt: '2026-01-01T00:00:00.000Z',
  reservationExpiresAt: PAST,
  reconcileShard: 'R#0',
  reconcileAt: PAST,
  ...fields,
});

/**
 * A Reconciler whose index returns one order in shard R#0, read back as `stored`, with recording
 * fakes for the writer and provider.
 */
function setup(
  stored: OrderRecord | undefined,
  provider: { lookup?: PaymentLookup | Error; voidAttempt?: VoidResult } = {},
  results: Partial<Record<'cancelExpired' | 'resolvePayment', TransitionResult>> = {},
) {
  const writes: Array<{ op: string; detail?: PaymentResolution | string }> = [];
  const voids: string[] = [];
  const candidates: CandidateSource = { due: async (shard) => ({ orderIds: shard === 'R#0' ? [ID] : [] }) };
  const writer: ReconciliationWriter = {
    cancelExpired: async () => (writes.push({ op: 'cancelExpired' }), results.cancelExpired ?? 'applied'),
    resolvePayment: async (_o, resolution) => (writes.push({ op: 'resolvePayment', detail: resolution }), results.resolvePayment ?? 'applied'),
    reschedule: async (_id, _seen, next) => (writes.push({ op: 'reschedule', detail: next }), 'applied'),
  };
  const gateway: PaymentRecoveryGateway = {
    lookup: async () => {
      if (provider.lookup instanceof Error) throw provider.lookup;
      return provider.lookup ?? { status: 'not_found' };
    },
    voidAttempt: async (key) => (voids.push(key), provider.voidAttempt ?? { status: 'voided' }),
  };
  const reconciler = new Reconciler({
    candidates,
    orders: { getRecord: async () => stored },
    writer,
    gateway,
    shards: 2,
    batchSize: 10,
    recheckDelayMs: 60_000,
    log: createLogger('silent'),
    now: () => NOW,
  });
  return { reconciler, writes, voids };
}

/** A PAYMENT_PENDING order whose payment check is already due. */
const pending = (fields: Partial<OrderRecord> = {}) =>
  record({ status: 'PAYMENT_PENDING', paymentClaimedAt: '2026-01-01T00:01:00.000Z', reconcileAt: PAST, ...fields });

describe('Reconciler', () => {
  it('cancels an expired reservation', async () => {
    const f = setup(record({}));
    expect(await f.reconciler.runOnce()).toMatchObject({ candidates: 1, expiredCancelled: 1 });
    expect(f.writes).toEqual([{ op: 'cancelExpired' }]);
  });

  it('skips a reservation that is not expired (stale index entry), writing nothing', async () => {
    const f = setup(record({ reservationExpiresAt: FUTURE, reconcileAt: FUTURE }));
    expect(await f.reconciler.runOnce()).toMatchObject({ skippedNotDue: 1, expiredCancelled: 0 });
    expect(f.writes).toEqual([]);
  });

  it('counts a lost race (the worker claimed first) as skippedRace', async () => {
    const f = setup(record({}), {}, { cancelExpired: 'conflict' });
    expect(await f.reconciler.runOnce()).toMatchObject({ skippedRace: 1, expiredCancelled: 0 });
  });

  it('skips PAYMENT_PENDING before its check time without asking the provider', async () => {
    const f = setup(pending({ reconcileAt: FUTURE }));
    expect(await f.reconciler.runOnce()).toMatchObject({ skippedNotDue: 1 });
    expect(f.writes).toEqual([]);
    expect(f.voids).toEqual([]);
  });

  it('an active in-flight payment is left alone and checked again later', async () => {
    const f = setup(pending(), { lookup: { status: 'in_flight', startedAt: PAST, voidable: false } });
    expect(await f.reconciler.runOnce()).toMatchObject({ skippedInFlight: 1, paymentCancelled: 0 });
    expect(f.voids).toEqual([]);
    expect(f.writes).toEqual([{ op: 'reschedule', detail: '2026-01-01T01:01:00.000Z' }]);
  });

  it('approved -> PAID with the provider reference; declined -> CANCELLED with its reason', async () => {
    const a = setup(pending(), { lookup: { status: 'approved', reference: 'sim_1' } });
    expect(await a.reconciler.runOnce()).toMatchObject({ paymentPaid: 1 });
    expect(a.writes).toEqual([{ op: 'resolvePayment', detail: { outcome: 'PAID', paymentReference: 'sim_1' } }]);
    const d = setup(pending(), { lookup: { status: 'declined', reason: 'PAYMENT_DECLINED' } });
    expect(await d.reconciler.runOnce()).toMatchObject({ paymentCancelled: 1 });
    expect(d.writes[0]?.detail).toEqual({ outcome: 'CANCELLED', cancelReason: 'PAYMENT_DECLINED' });
  });

  it('not_found is never enough to cancel: only a confirmed void is', async () => {
    const v = setup(pending(), { lookup: { status: 'not_found' }, voidAttempt: { status: 'voided' } });
    expect(await v.reconciler.runOnce()).toMatchObject({ paymentCancelled: 1 });
    expect(v.voids).toEqual([`order-${ID}`]);
    expect(v.writes[0]?.detail).toEqual({ outcome: 'CANCELLED', cancelReason: 'PAYMENT_VOIDED' });

    const refused = setup(pending(), {
      lookup: { status: 'not_found' },
      voidAttempt: { status: 'in_flight', startedAt: PAST, voidable: false },
    });
    expect(await refused.reconciler.runOnce()).toMatchObject({ skippedInFlight: 1, paymentCancelled: 0 });
    expect(refused.writes.map((w) => w.op)).toEqual(['reschedule']);
  });

  it('a stale in-flight attempt is voided; if approval won the race the order is PAID', async () => {
    const f = setup(pending(), {
      lookup: { status: 'in_flight', startedAt: PAST, voidable: true },
      voidAttempt: { status: 'approved', reference: 'sim_2' },
    });
    expect(await f.reconciler.runOnce()).toMatchObject({ paymentPaid: 1 });
    expect(f.writes[0]?.detail).toEqual({ outcome: 'PAID', paymentReference: 'sim_2' });
  });

  it('an unknown provider outcome leaves the order pending (reschedule only)', async () => {
    const f = setup(pending(), { lookup: new Error('provider unavailable') });
    expect(await f.reconciler.runOnce()).toMatchObject({ unresolved: 1, paymentCancelled: 0, paymentPaid: 0 });
    expect(f.writes.map((w) => w.op)).toEqual(['reschedule']);
  });

  it('a terminal order still in the index is skipped', async () => {
    const f = setup(record({ status: 'CANCELLED' }));
    expect(await f.reconciler.runOnce()).toMatchObject({ skippedRace: 1 });
    expect(f.writes).toEqual([]);
  });
});

/**
 * One shard whose oldest due page is entirely orders that keep failing, with newer due orders
 * behind it. The fake index behaves like the DynamoDB query: entries sorted by reconcileAt, a page
 * of at most `limit`, and a cursor (the last key) whenever the page is full.
 */
describe('Reconciler progress past a page of failing orders', () => {
  const BATCH = 25;
  /** The UUID for order `n`; its last 12 digits are `n`. */
  const id = (n: number) => `00000000-0000-4000-8000-${String(n).padStart(12, '0')}`;
  const FAILING = Array.from({ length: BATCH + 3 }, (_, i) => id(i + 1)); // more than one full page
  const NEWER = Array.from({ length: 4 }, (_, i) => id(100 + i));
  /** reconcileAt rises with n, so every failing order sorts before every newer one. */
  const reconcileAt = (orderId: string) => new Date(Date.parse(PAST) + Number(orderId.slice(-12)) * 1_000).toISOString();

  /**
   * Builds that shard: a fake index, and a writer that throws for every FAILING order and cancels
   * the others.
   */
  function shardFixture() {
    const index = new Map<string, string>([...FAILING, ...NEWER].map((o) => [o, reconcileAt(o)]));
    const queries: Array<{ cursor: CandidateCursor | undefined; orderIds: string[] }> = [];
    const candidates: CandidateSource = {
      due: async (shard, nowIso, limit, cursor) => {
        const after = cursor === undefined ? '' : `${String(cursor['reconcileAt'])}|${String(cursor['orderId'])}`;
        const page = [...index]
          .filter(([, at]) => at <= nowIso)
          .map(([orderId, at]) => ({ orderId, at, key: `${at}|${orderId}` }))
          .sort((a, b) => a.key.localeCompare(b.key))
          .filter((e) => shard === 'R#0' && e.key > after)
          .slice(0, limit);
        const orderIds = page.map((e) => e.orderId);
        queries.push({ cursor, orderIds });
        const last = page[page.length - 1];
        return page.length === limit && last !== undefined
          ? { orderIds, cursor: { reconcileShard: shard, reconcileAt: last.at, orderId: last.orderId } }
          : { orderIds };
      },
    };
    const attempts = new Map<string, number>();
    const cancelled: string[] = [];
    const writer: ReconciliationWriter = {
      cancelExpired: async (order) => {
        attempts.set(order.orderId, (attempts.get(order.orderId) ?? 0) + 1);
        if (FAILING.includes(order.orderId)) throw new Error('simulated: this order keeps failing');
        cancelled.push(order.orderId);
        index.delete(order.orderId); // a terminal move removes the index keys
        return 'applied';
      },
      resolvePayment: async () => 'applied',
      reschedule: async () => 'applied',
    };
    const deps = {
      candidates,
      orders: {
        getRecord: async (orderId: string) => record({ orderId, reservationExpiresAt: reconcileAt(orderId), reconcileAt: reconcileAt(orderId) }),
      },
      writer,
      gateway: { lookup: async () => ({ status: 'not_found' as const }), voidAttempt: async () => ({ status: 'voided' as const }) },
      shards: 1,
      batchSize: BATCH,
      recheckDelayMs: 60_000,
      log: createLogger('silent'),
      now: () => NOW,
    };
    return { deps, queries, attempts, cancelled };
  }

  afterEach(() => {
    vi.useRealTimers();
  });

  it('newer orders are reconciled while the older full page keeps failing; failed orders are retried later', async () => {
    const f = shardFixture();
    const reconciler = new Reconciler(f.deps);

    // Pass 1: the oldest full page; every order in it fails.
    expect(await reconciler.runOnce()).toMatchObject({ candidates: BATCH, errors: BATCH, expiredCancelled: 0 });
    expect(f.queries[0]).toEqual({ cursor: undefined, orderIds: FAILING.slice(0, BATCH) });

    // Pass 2 resumes after that page instead of re-reading it: the rest of the failing orders, then the newer ones.
    const m2 = await reconciler.runOnce();
    expect(f.queries[1]?.cursor).toMatchObject({ orderId: FAILING[BATCH - 1] });
    expect(f.queries[1]?.orderIds).toEqual([...FAILING.slice(BATCH), ...NEWER]);
    expect(m2).toMatchObject({ errors: FAILING.length - BATCH, expiredCancelled: NEWER.length });
    expect(f.cancelled.sort()).toEqual([...NEWER].sort());

    // The shard ran out of due entries, so pass 3 starts from the oldest again and retries the failures.
    expect(await reconciler.runOnce()).toMatchObject({ candidates: BATCH, errors: BATCH, expiredCancelled: 0 });
    expect(f.queries[2]).toEqual({ cursor: undefined, orderIds: FAILING.slice(0, BATCH) });
    for (const o of FAILING.slice(0, BATCH)) expect(f.attempts.get(o)).toBe(2);
    for (const o of NEWER) expect(f.attempts.get(o)).toBe(1); // cancelled once, then out of the index
  });

  it('run() waits the interval after every pass, including a full page where every order failed', async () => {
    const f = shardFixture();
    const events: string[] = [];
    /** Ends the pending wait; the injected wait replaces it each time it starts. */
    let release: () => void = () => undefined;
    /** Signals that a wait has begun; the injected wait calls it. */
    let waiting: () => void = () => undefined;
    let waitReached = new Promise<void>((r) => (waiting = r));
    const reconciler = new Reconciler({
      ...f.deps,
      candidates: { due: async (...args) => (events.push('pass'), f.deps.candidates.due(...args)) },
      wait: (ms) => {
        events.push(`wait ${ms}`);
        const gate = new Promise<void>((r) => (release = r));
        waiting();
        return gate;
      },
    });
    const done = reconciler.run(5_000);
    /** Lets pending callbacks run once. */
    const settle = () => new Promise((r) => setImmediate(r));

    for (let pass = 1; pass <= 3; pass++) {
      await waitReached;
      waitReached = new Promise<void>((r) => (waiting = r));
      // While the wait is pending, no further pass starts, however long we let the event loop run.
      for (let i = 0; i < 20; i++) await settle();
      expect(events.filter((e) => e === 'pass')).toHaveLength(pass);
      if (pass === 3) reconciler.stop();
      release();
    }
    await done;
    expect(events).toEqual(['pass', 'wait 5000', 'pass', 'wait 5000', 'pass', 'wait 5000']);
    expect(f.cancelled.sort()).toEqual([...NEWER].sort());
  });

  it('the default wait holds the next pass for the full interval and still ends early on stop()', async () => {
    vi.useFakeTimers({ now: NOW });
    const f = shardFixture();
    /** Number of passes so far: each pass queries the index once. */
    const passes = () => f.queries.length;
    const reconciler = new Reconciler(f.deps);
    const done = reconciler.run(1_000);

    await vi.advanceTimersByTimeAsync(0);
    expect(passes()).toBe(1); // the full page of failures did not trigger an immediate pass
    await vi.advanceTimersByTimeAsync(999);
    expect(passes()).toBe(1);
    await vi.advanceTimersByTimeAsync(1);
    expect(passes()).toBe(2);
    await vi.advanceTimersByTimeAsync(1_000);
    expect(passes()).toBe(3);

    // Graceful shutdown: stop() during the wait ends run() within one 100 ms slice, with no extra pass.
    reconciler.stop();
    await vi.advanceTimersByTimeAsync(100);
    await done;
    expect(passes()).toBe(3);
  });
});
