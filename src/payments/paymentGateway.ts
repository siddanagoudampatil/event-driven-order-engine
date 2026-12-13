import { createHash } from 'node:crypto';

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

export type ChargeResult =
  | { readonly status: 'approved'; readonly reference: string }
  | { readonly status: 'declined'; readonly reason: string };

/** The provider could not give an answer this time (timeout, 5xx). Retry later with the same key. */
export class TransientPaymentError extends Error {
  override readonly name = 'TransientPaymentError';
}

export interface PaymentGateway {
  charge(request: ChargeRequest): Promise<ChargeResult>;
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
 * It also honours idempotency keys the way a real provider would: the first outcome for a key is
 * recorded and replayed. `effects` counts distinct charges, for tests.
 */
export class SimulatedPaymentGateway implements PaymentGateway {
  private readonly outcomes = new Map<string, ChargeResult>();
  readonly calls: ChargeRequest[] = [];

  constructor(private readonly declineAboveCents: number) {}

  /** Number of distinct payment effects (idempotency keys that produced an outcome). */
  get effects(): number {
    return this.outcomes.size;
  }

  async charge(request: ChargeRequest): Promise<ChargeResult> {
    this.calls.push(request);
    const previous = this.outcomes.get(request.idempotencyKey);
    if (previous !== undefined) return previous;

    if (request.customerId.startsWith('flaky-') && request.deliveryAttempt <= 1) {
      throw new TransientPaymentError('simulated provider timeout (first delivery of a flaky- customer)');
    }
    let result: ChargeResult;
    if (request.customerId.startsWith('decline-')) {
      result = { status: 'declined', reason: 'PAYMENT_DECLINED' };
    } else if (request.amountCents > this.declineAboveCents) {
      result = { status: 'declined', reason: 'AMOUNT_LIMIT_EXCEEDED' };
    } else {
      const digest = createHash('sha256').update(request.idempotencyKey).digest('hex').slice(0, 20);
      result = { status: 'approved', reference: `sim_${digest}` };
    }
    this.outcomes.set(request.idempotencyKey, result);
    return result;
  }
}

export const paymentIdempotencyKey = (orderId: string) => `order-${orderId}`;
