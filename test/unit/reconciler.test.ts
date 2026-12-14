import { describe, expect, it } from 'vitest';
import { createLogger } from '#src/logger';
import type { PaymentLookup, PaymentRecoveryGateway, VoidResult } from '#src/payments/paymentGateway';
import { Reconciler, type CandidateSource } from '#src/reconciler/reconciler';
import type { PaymentResolution, ReconciliationWriter, TransitionResult } from '#src/repositories/orderTransitions';
import type { OrderRecord } from '#src/types';

const NOW = new Date('2026-01-01T01:00:00.000Z');
const PAST = '2026-01-01T00:15:00.000Z';
const FUTURE = '2026-01-01T02:00:00.000Z';
const ID = '11111111-1111-4111-8111-000000000001';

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

function setup(
  stored: OrderRecord | undefined,
  provider: { lookup?: PaymentLookup | Error; voidAttempt?: VoidResult } = {},
  results: Partial<Record<'cancelExpired' | 'resolvePayment', TransitionResult>> = {},
) {
  const writes: Array<{ op: string; detail?: PaymentResolution | string }> = [];
  const voids: string[] = [];
  const candidates: CandidateSource = { due: async (shard) => (shard === 'R#0' ? [ID] : []) };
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
