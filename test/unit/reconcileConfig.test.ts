/**
 * Unit tests for the reservation, payment-check and reconciler settings: defaults, overrides and
 * startup validation.
 */

import { describe, expect, it } from 'vitest';
import { parseConfig } from '#src/config';

describe('reservation and reconciler settings', () => {
  it('defaults: 15 min reservation, 30 min payment check, 60 s provider attempt window', () => {
    const c = parseConfig({});
    expect(c.reconciliation).toEqual({
      reservationTimeoutMs: 900_000,
      paymentPendingTimeoutMs: 1_800_000,
      shards: 4,
      intervalMs: 30_000,
      batchSize: 25,
    });
    expect(c.paymentAttemptWindowMs).toBe(60_000);
    expect(c.paymentAttemptsTable).toBe('PaymentAttempts');
    expect(c.orderLifecycleQueue).toBe('order-lifecycle-events');
  });

  it('reads overrides from the environment', () => {
    const c = parseConfig({ RESERVATION_TIMEOUT_MS: '2000', RECONCILER_BATCH_SIZE: '100', RECONCILE_SHARDS: '8' });
    expect(c.reconciliation).toMatchObject({ reservationTimeoutMs: 2_000, batchSize: 100, shards: 8 });
  });

  it.each([
    ['RESERVATION_TIMEOUT_MS', '999'],
    ['RESERVATION_TIMEOUT_MS', '1.5'],
    ['RESERVATION_TIMEOUT_MS', 'soon'],
    ['RESERVATION_TIMEOUT_MS', String(7 * 24 * 3_600_000 + 1)],
    ['PAYMENT_PENDING_TIMEOUT_MS', '0'],
    ['RECONCILER_BATCH_SIZE', '0'],
    ['RECONCILER_BATCH_SIZE', '101'],
    ['RECONCILE_SHARDS', '65'],
    ['PAYMENT_ATTEMPT_WINDOW_MS', '-1'],
  ])('rejects %s=%s at startup', (key, value) => {
    expect(() => parseConfig({ [key]: value })).toThrow(new RegExp(key));
  });

  it('the payment check must come after the worker may give up and after the provider window', () => {
    expect(() => parseConfig({ PAYMENT_PENDING_TIMEOUT_MS: '120000' })).toThrow(/WORKER_MAX_PROCESSING_SECONDS/);
    expect(() => parseConfig({ PAYMENT_PENDING_TIMEOUT_MS: '200000', PAYMENT_ATTEMPT_WINDOW_MS: '200000' })).toThrow(
      /PAYMENT_ATTEMPT_WINDOW_MS/,
    );
    expect(parseConfig({ PAYMENT_PENDING_TIMEOUT_MS: '120001' }).reconciliation.paymentPendingTimeoutMs).toBe(120_001);
  });
});
