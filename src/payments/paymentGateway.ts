/**
 * The payment provider interfaces and the deterministic simulated provider used in place of a real
 * one.
 */

import { createHash } from 'node:crypto';
import {
  InMemoryPaymentAttemptStore,
  type FinalOutcome,
  type PaymentAttempt,
  type PaymentAttemptStore,
} from './paymentAttemptStore';

/** One charge for an order, identified by its stable idempotency key. */
export interface ChargeRequest {
  /**
   * Stable per order (`order-<orderId>`). A real provider must honour it: repeated calls with the
   * same key return the original outcome and reference and never charge twice. This is what makes
   * "payment succeeded but the saga write did not commit" safe to retry.
   */
  readonly idempotencyKey: string;
  readonly orderId: string;
  readonly customerId: string;
  readonly amountCents: number;
  /** SQS ApproximateReceiveCount of the message driving this attempt (1 = first delivery). */
  readonly deliveryAttempt: number;
}

/** A charge ends approved with a reference or declined with a reason. */
export type ChargeResult = FinalOutcome;

/** Decline reason for a key that was voided before any charge could happen. */
export const PAYMENT_VOIDED = 'PAYMENT_VOIDED';

/**
 * What the provider knows about a key. `in_flight` carries the provider's own verdict on whether the
 * attempt can still charge (`voidable: false`) or is past its attempt window and can never charge
 * (`voidable: true`). A voided key reads as declined with PAYMENT_VOIDED.
 */
export type PaymentLookup =
  | ChargeResult
  | { readonly status: 'in_flight'; readonly startedAt: string; readonly voidable: boolean }
  | { readonly status: 'not_found' };

/**
 * voidAttempt either voids the key (no charge can ever happen for it), or reports the outcome that
 * won the race, or refuses because an attempt is still active.
 */
export type VoidResult =
  | { readonly status: 'voided' }
  | ChargeResult
  | { readonly status: 'in_flight'; readonly startedAt: string; readonly voidable: false };

/** The provider could not give an answer this time (timeout, 5xx). Retry later with the same key. */
export class TransientPaymentError extends Error {
  override readonly name = 'TransientPaymentError';
}

/** What the payment worker needs. */
export interface PaymentGateway {
  /** Charges once per idempotency key; a repeated call returns the original outcome. */
  charge(request: ChargeRequest): Promise<ChargeResult>;
}

/** What the reconciler needs to resolve a stuck PAYMENT_PENDING order, with the same key. */
export interface PaymentRecoveryGateway {
  /** What the provider currently knows about the key. */
  lookup(idempotencyKey: string): Promise<PaymentLookup>;
  /** Tries to make sure the key can never charge; see VoidResult. */
  voidAttempt(idempotencyKey: string): Promise<VoidResult>;
}

/** Configuration and test hooks for SimulatedPaymentGateway. */
export interface SimulatedPaymentGatewayOptions {
  /** Where attempts are recorded. Default: in memory (one process). The binaries use DynamoDB. */
  readonly store?: PaymentAttemptStore;
  /** An IN_FLIGHT attempt older than this can no longer charge, so it may be voided. Default 60 s. */
  readonly attemptWindowMs?: number;
  /** The provider's clock. */
  readonly now?: () => Date;
  /** How long a second charge for a key waits for an in-flight attempt before failing transiently. */
  readonly inFlightWaitMs?: number;
  /**
   * Test hook between recording IN_FLIGHT and finalizing: await to pause the attempt, throw to
   * simulate a crash that leaves the attempt IN_FLIGHT.
   */
  readonly beforeFinalize?: (request: ChargeRequest) => Promise<void>;
}

/**
 * Deterministic stand-in for a payment provider:
 * - declines when amountCents > declineAboveCents, or customerId starts with `decline-`;
 * - for `flaky-` customers, fails transiently on the first delivery and succeeds on redelivery.
 *   The decision uses the message's receive count, not process memory, so it survives a worker
 *   restart;
 * - otherwise approves with a reference derived from the idempotency key, so a repeated charge
 *   returns the same reference.
 *
 * It honours idempotency keys the way a real provider would: each key has one attempt, recorded in
 * a PaymentAttemptStore (IN_FLIGHT, then APPROVED or DECLINED), and its outcome is replayed. A key
 * can be voided when it has no attempt, or when its attempt is older than the attempt window: the
 * provider's guarantee that such an attempt can never charge. A charge for a voided key is declined
 * with PAYMENT_VOIDED. `effects` counts the distinct keys this instance finalized, for tests.
 */
export class SimulatedPaymentGateway implements PaymentGateway, PaymentRecoveryGateway {
  readonly calls: ChargeRequest[] = [];
  private readonly finalized = new Set<string>();
  private readonly store: PaymentAttemptStore;
  private readonly attemptWindowMs: number;
  private readonly now: () => Date;

  constructor(
    private readonly declineAboveCents: number,
    private readonly options: SimulatedPaymentGatewayOptions = {},
  ) {
    this.store = options.store ?? new InMemoryPaymentAttemptStore();
    this.attemptWindowMs = options.attemptWindowMs ?? 60_000;
    this.now = options.now ?? (() => new Date());
  }

  /** Number of distinct payment effects (idempotency keys this instance gave an outcome). */
  get effects(): number {
    return this.finalized.size;
  }

  /**
   * Replays a recorded outcome, or begins one attempt for the key and decides it. A concurrent
   * call for the same key waits for that attempt instead of starting a second one, so a key can
   * charge at most once. If the attempt was voided before it finalized, nothing was charged.
   */
  async charge(request: ChargeRequest): Promise<ChargeResult> {
    this.calls.push(request);
    const key = request.idempotencyKey;
    const waitUntil = Date.now() + (this.options.inFlightWaitMs ?? 2_000);
    for (;;) {
      const existing = await this.store.get(key);
      const final = existing === undefined ? undefined : outcomeOf(existing);
      if (final !== undefined) return final;
      if (existing === undefined) {
        if (request.customerId.startsWith('flaky-') && request.deliveryAttempt <= 1) {
          throw new TransientPaymentError('simulated provider timeout (first delivery of a flaky- customer)');
        }
        if (await this.store.begin(key, this.now().toISOString())) break;
        continue; // another caller began first
      }
      // Another call is processing this key: wait for its outcome, as a provider holds a duplicate.
      if (Date.now() > waitUntil) throw new TransientPaymentError('an attempt for this key is still in progress');
      await new Promise((r) => setTimeout(r, 25));
    }

    await this.options.beforeFinalize?.(request);
    const decided = this.decide(request);
    if (await this.store.finalize(key, decided, this.now().toISOString())) {
      this.finalized.add(key);
      return decided;
    }
    // Voided while this attempt was in flight (it was past the window): nothing was charged.
    const after = await this.store.get(key);
    return (after === undefined ? undefined : outcomeOf(after)) ?? { status: 'declined', reason: PAYMENT_VOIDED };
  }

  /** Reports the key's outcome, or that it is in flight and whether its attempt window has passed. */
  async lookup(idempotencyKey: string): Promise<PaymentLookup> {
    const attempt = await this.store.get(idempotencyKey);
    if (attempt === undefined) return { status: 'not_found' };
    return outcomeOf(attempt) ?? { status: 'in_flight', startedAt: attempt.startedAt, voidable: this.isStale(attempt) };
  }

  /** Voids the key if no attempt can still charge; otherwise reports the outcome or the active attempt. */
  async voidAttempt(idempotencyKey: string): Promise<VoidResult> {
    const now = this.now();
    const staleBefore = new Date(now.getTime() - this.attemptWindowMs).toISOString();
    if (await this.store.void(idempotencyKey, now.toISOString(), staleBefore)) return { status: 'voided' };
    const attempt = await this.store.get(idempotencyKey);
    if (attempt === undefined) throw new TransientPaymentError('void refused but no attempt found; retry');
    if (attempt.state === 'VOIDED') return { status: 'voided' };
    return outcomeOf(attempt) ?? { status: 'in_flight', startedAt: attempt.startedAt, voidable: false };
  }

  /** Whether the attempt started at least one attempt window ago, so it can no longer charge. */
  private isStale(attempt: PaymentAttempt): boolean {
    return new Date(attempt.startedAt).getTime() <= this.now().getTime() - this.attemptWindowMs;
  }

  /** The simulated decision: decline for `decline-` customers or amounts over the limit, else approve. */
  private decide(request: ChargeRequest): ChargeResult {
    if (request.customerId.startsWith('decline-')) return { status: 'declined', reason: 'PAYMENT_DECLINED' };
    if (request.amountCents > this.declineAboveCents) return { status: 'declined', reason: 'AMOUNT_LIMIT_EXCEEDED' };
    const digest = createHash('sha256').update(request.idempotencyKey).digest('hex').slice(0, 20);
    return { status: 'approved', reference: `sim_${digest}` };
  }
}

/** The final outcome recorded on an attempt, or undefined while it is IN_FLIGHT. */
function outcomeOf(attempt: PaymentAttempt): ChargeResult | undefined {
  switch (attempt.state) {
    case 'APPROVED':
      return { status: 'approved', reference: attempt.reference ?? '' };
    case 'DECLINED':
      return { status: 'declined', reason: attempt.reason ?? 'PAYMENT_DECLINED' };
    case 'VOIDED':
      return { status: 'declined', reason: PAYMENT_VOIDED };
    case 'IN_FLIGHT':
      return undefined;
  }
}

/** The provider idempotency key for an order, shared by the worker and the reconciler. */
export const paymentIdempotencyKey = (orderId: string) => `order-${orderId}`;
