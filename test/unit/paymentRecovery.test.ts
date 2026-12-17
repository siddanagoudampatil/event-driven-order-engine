/**
 * Unit tests for the simulated provider's lookup and void, which the reconciler uses to settle
 * stuck payments.
 */

import { describe, expect, it } from 'vitest';
import { InMemoryPaymentAttemptStore } from '#src/payments/paymentAttemptStore';
import { SimulatedPaymentGateway, type ChargeRequest } from '#src/payments/paymentGateway';

const KEY = 'order-11111111-1111-4111-8111-111111111111';
/** A charge request for the test's fixed order key. */
const req = (customerId = 'cust', deliveryAttempt = 1): ChargeRequest => ({
  idempotencyKey: KEY,
  orderId: '11111111-1111-4111-8111-111111111111',
  customerId,
  amountCents: 100,
  deliveryAttempt,
});

/** A provider clock the test moves, and a barrier that holds a charge after IN_FLIGHT is recorded. */
function setup() {
  let now = new Date('2026-01-01T00:00:00.000Z');
  const store = new InMemoryPaymentAttemptStore();
  let release: (() => void) | undefined;
  let reached: (() => void) | undefined;
  const atBarrier = new Promise<void>((r) => (reached = r));
  const paused = new SimulatedPaymentGateway(1_000, {
    store,
    attemptWindowMs: 60_000,
    now: () => now,
    beforeFinalize: () => {
      reached?.();
      return new Promise<void>((r) => (release = r));
    },
  });
  const recovery = new SimulatedPaymentGateway(1_000, { store, attemptWindowMs: 60_000, now: () => now });
  return {
    store,
    paused,
    recovery,
    atBarrier,
    resume: () => release?.(),
    advance: (ms: number) => (now = new Date(now.getTime() + ms)),
  };
}

describe('simulated provider: lookup and void', () => {
  it('reports not_found, then the definitive outcome, for the same key', async () => {
    const g = new SimulatedPaymentGateway(1_000);
    expect(await g.lookup(KEY)).toEqual({ status: 'not_found' });
    const approved = await g.charge(req());
    expect(await g.lookup(KEY)).toEqual(approved);
    const d = new SimulatedPaymentGateway(1_000);
    await d.charge(req('decline-x'));
    expect(await d.lookup(KEY)).toEqual({ status: 'declined', reason: 'PAYMENT_DECLINED' });
  });

  it('a fresh IN_FLIGHT attempt is active: lookup says not voidable and void is refused', async () => {
    const f = setup();
    const charging = f.paused.charge(req());
    await f.atBarrier;
    f.advance(59_999);
    expect(await f.recovery.lookup(KEY)).toMatchObject({ status: 'in_flight', voidable: false });
    expect(await f.recovery.voidAttempt(KEY)).toMatchObject({ status: 'in_flight', voidable: false });
    f.resume();
    expect(await charging).toMatchObject({ status: 'approved' });
    expect(f.paused.effects).toBe(1);
  });

  it('a stale IN_FLIGHT attempt can be voided, and the resumed attempt then cannot charge', async () => {
    const f = setup();
    const charging = f.paused.charge(req());
    await f.atBarrier;
    f.advance(60_000);
    expect(await f.recovery.lookup(KEY)).toMatchObject({ status: 'in_flight', voidable: true });
    expect(await f.recovery.voidAttempt(KEY)).toEqual({ status: 'voided' });
    f.resume();
    expect(await charging).toEqual({ status: 'declined', reason: 'PAYMENT_VOIDED' });
    expect(f.paused.effects).toBe(0);
    expect((await f.store.get(KEY))?.state).toBe('VOIDED');
    // Any later charge with the key is refused too.
    expect(await f.recovery.charge(req('cust', 7))).toEqual({ status: 'declined', reason: 'PAYMENT_VOIDED' });
  });

  it('voiding a key with no attempt blocks a later charge; voiding a finished key returns its outcome', async () => {
    const g = new SimulatedPaymentGateway(1_000);
    expect(await g.voidAttempt(KEY)).toEqual({ status: 'voided' });
    expect(await g.charge(req())).toEqual({ status: 'declined', reason: 'PAYMENT_VOIDED' });
    expect(g.effects).toBe(0);

    const h = new SimulatedPaymentGateway(1_000);
    const approved = await h.charge(req());
    expect(await h.voidAttempt(KEY)).toEqual(approved);
  });

  it('a second charge for a key waits for the in-flight one and gets the same outcome', async () => {
    const f = setup();
    const first = f.paused.charge(req());
    await f.atBarrier;
    const second = f.recovery.charge(req('cust', 2));
    setTimeout(() => f.resume(), 50);
    const [a, b] = await Promise.all([first, second]);
    expect(b).toEqual(a);
    expect(f.paused.effects + f.recovery.effects).toBe(1);
  });
});
