/**
 * The reconciler: finds orders left in a live status past their deadline and moves them to a
 * terminal state.
 */

import { QueryCommand, type DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb';
import { allReconcileShards } from '#src/domain/events';
import type { Logger } from '#src/logger';
import {
  paymentIdempotencyKey,
  PAYMENT_VOIDED,
  type PaymentLookup,
  type PaymentRecoveryGateway,
  type VoidResult,
} from '#src/payments/paymentGateway';
import type { PaymentResolution, ReconciliationWriter, TransitionResult } from '#src/repositories/orderTransitions';
import { toPublicOrder } from '#src/repositories/orders';
import type { OrderRecord } from '#src/types';

export const RECONCILE_INDEX = 'ReconcileByDeadline';

/** Counts for one pass. Every candidate lands in exactly one of the outcome buckets. */
export interface ReconcileMetrics {
  candidates: number;
  /** INVENTORY_RESERVED past its deadline -> CANCELLED (RESERVATION_EXPIRED). */
  expiredCancelled: number;
  /** PAYMENT_PENDING resolved to the provider's approval. */
  paymentPaid: number;
  /** PAYMENT_PENDING resolved by a definitive decline or a confirmed void. */
  paymentCancelled: number;
  /** The base table says it is not due yet (the index lags or the deadline moved). */
  skippedNotDue: number;
  /** Another component changed the order first; nothing was written. */
  skippedRace: number;
  /** The provider says the attempt is still active: checked again later. */
  skippedInFlight: number;
  /** The provider's outcome could not be determined: left PAYMENT_PENDING, logged to investigate. */
  unresolved: number;
  /** A write failed or its outcome is unknown; the next pass retries (every write is idempotent). */
  errors: number;
  durationMs: number;
}

/** The ReconcileMetrics counter that one candidate's outcome increments. */
type Bucket = Exclude<keyof ReconcileMetrics, 'candidates' | 'durationMs'>;

/** Where the next page of a shard starts: the index's LastEvaluatedKey. Opaque to the reconciler. */
export type CandidateCursor = Record<string, unknown>;

/** One page of due candidates. `cursor` is absent when the shard has no more due entries. */
export interface CandidatePage {
  orderIds: string[];
  cursor?: CandidateCursor;
}

/** Orders due for a look, from the sparse ReconcileByDeadline index (eventually consistent). */
export interface CandidateSource {
  /**
   * Up to `limit` order ids in `shard` whose check time is at or before `nowIso`, oldest first.
   * The index is eventually consistent, so each id is only a candidate to re-check.
   */
  due(shard: string, nowIso: string, limit: number, cursor?: CandidateCursor): Promise<CandidatePage>;
}

/** CandidateSource that queries the ReconcileByDeadline index of the Orders table. */
export class DynamoCandidateSource implements CandidateSource {
  constructor(
    private readonly doc: DynamoDBDocumentClient,
    private readonly ordersTable: string,
  ) {}

  /** One index query page; the cursor is DynamoDB's LastEvaluatedKey. */
  async due(shard: string, nowIso: string, limit: number, cursor?: CandidateCursor): Promise<CandidatePage> {
    const out = await this.doc.send(
      new QueryCommand({
        TableName: this.ordersTable,
        IndexName: RECONCILE_INDEX,
        KeyConditionExpression: 'reconcileShard = :s AND reconcileAt <= :now',
        ExpressionAttributeValues: { ':s': shard, ':now': nowIso },
        Limit: limit,
        ...(cursor === undefined ? {} : { ExclusiveStartKey: cursor }),
      }),
    );
    const orderIds = (out.Items ?? []).map((i) => String(i['orderId']));
    return out.LastEvaluatedKey === undefined ? { orderIds } : { orderIds, cursor: out.LastEvaluatedKey };
  }
}

/** The data sources, writer, provider and settings a Reconciler is built from. */
export interface ReconcilerDeps {
  readonly candidates: CandidateSource;
  /** Order reads: `getRecord` returns the stored order with its reconciliation fields (read consistently). */
  readonly orders: { getRecord(orderId: string, options: { consistent: boolean }): Promise<OrderRecord | undefined> };
  readonly writer: ReconciliationWriter;
  readonly gateway: PaymentRecoveryGateway;
  readonly shards: number;
  /** Candidates read per shard per pass. */
  readonly batchSize: number;
  /** How much later to look again at an active or unresolved payment. */
  readonly recheckDelayMs: number;
  readonly log: Logger;
  readonly now?: () => Date;
  /** Candidates processed at once. */
  readonly concurrency?: number;
  /**
   * The wait between passes. Defaults to a sleep that ends early on stop(). Tests inject one to
   * observe that every pass is followed by a wait.
   */
  readonly wait?: (ms: number) => Promise<void>;
}

/**
 * Finds orders that can be stuck and moves them to a terminal state, never on a timer alone:
 *
 * - INVENTORY_RESERVED past reservationExpiresAt -> CANCELLED (RESERVATION_EXPIRED), releasing
 *   stock and emitting ORDER_CANCELLED in one transaction conditioned on the status AND the deadline.
 * - PAYMENT_PENDING past its check time: ask the provider about the order's payment key.
 *     approved                         -> PAID
 *     declined                         -> CANCELLED (the provider's reason)
 *     in flight, still active          -> look again later
 *     not found, or in flight but stale -> voidAttempt (conditional, provider-side):
 *         voided -> CANCELLED (PAYMENT_VOIDED); an outcome that won the race -> act on it;
 *         refused (active) -> look again later
 *     no answer (provider error)        -> leave PAYMENT_PENDING, log `investigate: true`
 *
 * Candidates come from the index; the decision uses a consistent read and every write conditions on
 * the current status, so racing the worker (or another reconciler) is safe and a second pass over
 * the same data changes nothing.
 */
export class Reconciler {
  private stopping = false;
  private readonly now: () => Date;
  private readonly wait: (ms: number) => Promise<void>;
  /**
   * Per shard, where the next pass resumes. Each pass reads one page per shard and moves past it
   * whatever happened to its orders, so a page of orders that keep failing cannot hide newer due
   * orders behind it. When a shard runs out of due entries its cursor is dropped and the next pass
   * starts from the oldest again, which is when failed orders are retried.
   */
  private readonly cursors = new Map<string, CandidateCursor>();

  constructor(private readonly deps: ReconcilerDeps) {
    this.now = deps.now ?? (() => new Date());
    this.wait = deps.wait ?? ((ms) => this.idle(ms));
  }

  /** Asks run() to stop after the in-flight pass; the default wait also ends early. */
  stop(): void {
    this.stopping = true;
  }

  /**
   * One pass: one page of up to batchSize due candidates per shard, resuming where the last pass
   * stopped. Each cursor moves past its page whatever happened to its orders, so orders that keep
   * failing cannot hide newer due orders.
   */
  async runOnce(): Promise<ReconcileMetrics> {
    const started = Date.now();
    const nowIso = this.now().toISOString();
    const metrics: ReconcileMetrics = {
      candidates: 0,
      expiredCancelled: 0,
      paymentPaid: 0,
      paymentCancelled: 0,
      skippedNotDue: 0,
      skippedRace: 0,
      skippedInFlight: 0,
      unresolved: 0,
      errors: 0,
      durationMs: 0,
    };
    const ids: string[] = [];
    for (const shard of allReconcileShards(this.deps.shards)) {
      const page = await this.deps.candidates.due(shard, nowIso, this.deps.batchSize, this.cursors.get(shard));
      if (page.cursor === undefined) this.cursors.delete(shard);
      else this.cursors.set(shard, page.cursor);
      ids.push(...page.orderIds);
    }
    metrics.candidates = ids.length;
    let next = 0;
    /** Each worker takes the next unprocessed candidate until the list is exhausted. */
    const worker = async () => {
      while (next < ids.length) {
        const orderId = ids[next++] as string;
        metrics[await this.reconcileOne(orderId, nowIso)]++;
      }
    };
    await Promise.all(Array.from({ length: Math.min(this.deps.concurrency ?? 10, ids.length) }, worker));
    metrics.durationMs = Date.now() - started;
    return metrics;
  }

  /**
   * Runs passes until stop(), waiting `intervalMs` after every pass: after a full page, an empty
   * one, a pass where every order failed, and a pass that threw. The wait bounds the load a backlog
   * or a run of failures can put on the tables and the provider; a backlog drains at up to
   * batchSize × shards orders per interval.
   */
  async run(intervalMs: number): Promise<void> {
    while (!this.stopping) {
      try {
        const m = await this.runOnce();
        this.deps.log.info(m, 'reconcile tick');
      } catch (err) {
        this.deps.log.error({ err }, 'reconcile pass failed; retrying after the interval');
      }
      if (this.stopping) break;
      await this.wait(intervalMs);
    }
    this.deps.log.info('reconciler stopped');
  }

  /** The default wait: sleeps up to `ms`, ending early on stop(). */
  private async idle(ms: number): Promise<void> {
    const until = Date.now() + ms;
    while (!this.stopping && Date.now() < until) {
      await new Promise((r) => setTimeout(r, Math.min(100, until - Date.now())));
    }
  }

  /**
   * Decides and acts on one candidate from a strongly consistent read of the order, never from the
   * index entry alone. Every write it makes is conditioned on the status it read, so racing the
   * worker cannot release stock twice. Failures are counted, not thrown, so one bad order cannot
   * end the pass.
   */
  private async reconcileOne(orderId: string, nowIso: string): Promise<Bucket> {
    const log = this.deps.log.child({ orderId });
    try {
      const record = await this.deps.orders.getRecord(orderId, { consistent: true });
      if (record === undefined) {
        log.warn('index entry for a missing order; skipping');
        return 'skippedRace';
      }
      if (record.status === 'INVENTORY_RESERVED') {
        if (record.reservationExpiresAt === undefined || record.reservationExpiresAt > nowIso) return 'skippedNotDue';
        const r = await this.deps.writer.cancelExpired(toPublicOrder(record), nowIso);
        if (r === 'applied') log.info({ cancelReason: 'RESERVATION_EXPIRED' }, 'expired reservation cancelled; stock released');
        return r === 'applied' ? 'expiredCancelled' : 'skippedRace';
      }
      if (record.status === 'PAYMENT_PENDING') {
        if (record.reconcileAt === undefined || record.reconcileAt > nowIso) return 'skippedNotDue';
        return await this.resolvePayment(record, nowIso, log);
      }
      return 'skippedRace'; // already terminal; the index has not caught up
    } catch (err) {
      log.error({ err }, 'reconcile failed for order; the next pass retries');
      return 'errors';
    }
  }

  /**
   * Asks the provider about the order's payment key, voiding it when no attempt can still charge,
   * and applies the answer. The order stays PAYMENT_PENDING until the provider gives a definitive
   * one, and a payment that was never found cancels it only after a confirmed void, so no charge can
   * land on a cancelled order.
   */
  private async resolvePayment(record: OrderRecord, nowIso: string, log: Logger): Promise<Bucket> {
    const key = paymentIdempotencyKey(record.orderId);
    let answer: PaymentLookup | VoidResult;
    try {
      answer = await this.deps.gateway.lookup(key);
      // Only the provider decides whether an attempt can no longer charge; it voids conditionally.
      if (answer.status === 'not_found' || (answer.status === 'in_flight' && answer.voidable)) {
        answer = await this.deps.gateway.voidAttempt(key);
      }
    } catch (err) {
      log.error(
        { err, investigate: true, paymentClaimedAt: record.paymentClaimedAt },
        'payment outcome unknown; order left PAYMENT_PENDING',
      );
      await this.reschedule(record, nowIso, log);
      return 'unresolved';
    }

    let resolution: PaymentResolution;
    switch (answer.status) {
      case 'approved':
        resolution = { outcome: 'PAID', paymentReference: answer.reference };
        break;
      case 'declined':
        resolution = { outcome: 'CANCELLED', cancelReason: answer.reason };
        break;
      case 'voided':
        resolution = { outcome: 'CANCELLED', cancelReason: PAYMENT_VOIDED };
        break;
      case 'in_flight':
        log.info({ startedAt: answer.startedAt }, 'payment attempt still active; checking again later');
        await this.reschedule(record, nowIso, log);
        return 'skippedInFlight';
    }
    const r: TransitionResult = await this.deps.writer.resolvePayment(toPublicOrder(record), resolution, nowIso);
    if (r === 'conflict') return 'skippedRace';
    log.info({ resolution }, 'stuck payment resolved from the provider outcome');
    return resolution.outcome === 'PAID' ? 'paymentPaid' : 'paymentCancelled';
  }

  /**
   * Moves the order's next check later, only if the order is unchanged since it was read. A failure
   * is only logged, since the next pass sees the order again.
   */
  private async reschedule(record: OrderRecord, nowIso: string, log: Logger): Promise<void> {
    if (record.reconcileAt === undefined) return;
    const nextAt = new Date(new Date(nowIso).getTime() + this.deps.recheckDelayMs).toISOString();
    try {
      await this.deps.writer.reschedule(record.orderId, record.reconcileAt, nextAt);
    } catch (err) {
      log.warn({ err }, 'could not reschedule; the order is checked again next pass');
    }
  }
}
