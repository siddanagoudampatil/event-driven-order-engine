/**
 * The payment worker: consumes ORDER_CREATED events from SQS and runs the payment step of the
 * order saga.
 */

import {
  ChangeMessageVisibilityCommand,
  DeleteMessageCommand,
  ReceiveMessageCommand,
  type Message,
  type SQSClient,
} from '@aws-sdk/client-sqs';
import { z } from 'zod';
import type { WorkerSettings } from '#src/config';
import { AmbiguousWriteError, InventoryContentionError } from '#src/errors';
import type { Logger } from '#src/logger';
import {
  paymentIdempotencyKey,
  TransientPaymentError,
  type PaymentGateway,
} from '#src/payments/paymentGateway';
import type { PaymentClaimRepository } from '#src/repositories/orderTransitions';
import type { OrdersRepository } from '#src/repositories/orders';
import {
  EventAlreadyProcessedError,
  OrderStateConflictError,
  type SagaDecision,
  type SagaRepository,
} from '#src/repositories/saga';
import { OrderEventEnvelopeSchema, OrderEventTypeSchema, type Order, type OrderCreatedEnvelope, type OrderEventEnvelope } from '#src/types';
import { describeIssues } from '#src/validation';

/**
 * What happened to one message. Only outcomes marked "ack" delete it; everything else leaves it
 * on the queue, so SQS redelivers it after the visibility timeout and, after maxReceiveCount
 * receives, moves it to the DLQ.
 */
export type MessageOutcome =
  | 'paid' // ack: committed PAID
  | 'cancelled' // ack: committed CANCELLED + stock released
  | 'duplicate' // ack: eventId already in ProcessedEvents, no second effect
  | 'stale' // ack: order already PAID/CANCELLED (or otherwise finished); nothing to do, no charge
  | 'expired' // ack: reservation deadline passed before the claim; cancelled + stock released
  | 'ignored' // ack: ORDER_CANCELLED, not for this worker (it belongs on order-lifecycle-events)
  | 'retry' // keep: transient payment failure, made visible again after retryDelaySeconds
  | 'invalid' // keep: unparseable or unknown event type -> DLQ via redrive
  | 'failed'; // keep: unresolved error or unknown outcome -> redelivered

/** Outcomes whose message is deleted from the queue. */
const ACK: ReadonlySet<MessageOutcome> = new Set(['paid', 'cancelled', 'duplicate', 'stale', 'expired', 'ignored']);
/** A permissive parse of an invalid message, used only to pick ids out of it for the log line. */
const LooseEnvelope = z.object({ eventId: z.unknown(), eventType: z.unknown(), orderId: z.unknown() }).partial();

/** Max length of any value copied from an invalid message into a log line. */
const MAX_LOGGED_VALUE_CHARS = 100;

/** A field from an untrusted message, logged only if it is a short string. */
const loggable = (value: unknown): string | undefined =>
  typeof value === 'string' && value.length <= MAX_LOGGED_VALUE_CHARS ? value : undefined;

/** A validated event, or the reason the message body was rejected. */
export type ParsedMessage =
  | { readonly ok: true; readonly event: OrderEventEnvelope }
  | { readonly ok: false; readonly reason: string; readonly eventId?: string; readonly orderId?: string };

/**
 * Validates a message body. Unknown event types and schema versions are rejected, not guessed.
 * The rejection reason is size-capped (a few issues, a bounded length), and only short string ids
 * are echoed, so an oversized or hostile message cannot produce an oversized log line.
 */
export function parseMessageBody(body: string | undefined): ParsedMessage {
  let json: unknown;
  try {
    json = JSON.parse(body ?? '');
  } catch {
    return { ok: false, reason: 'body is not JSON' };
  }
  const parsed = OrderEventEnvelopeSchema.safeParse(json);
  if (parsed.success) return { ok: true, event: parsed.data };
  const loose = LooseEnvelope.safeParse(json);
  const eventId = loose.success ? loggable(loose.data.eventId) : undefined;
  const orderId = loose.success ? loggable(loose.data.orderId) : undefined;
  const ids = { ...(eventId !== undefined ? { eventId } : {}), ...(orderId !== undefined ? { orderId } : {}) };
  if (loose.success && !OrderEventTypeSchema.safeParse(loose.data.eventType).success) {
    const type = loggable(loose.data.eventType);
    return { ok: false, reason: `unknown event type ${type !== undefined ? JSON.stringify(type) : '(not a short string)'}`, ...ids };
  }
  return { ok: false, reason: `invalid envelope: ${describeIssues(parsed.error.issues)}`, ...ids };
}

/** The queue, repositories, provider and settings a PaymentWorker is built from. */
export interface PaymentWorkerDeps {
  readonly sqs: SQSClient;
  readonly queueUrl: string;
  readonly orders: OrdersRepository;
  readonly saga: SagaRepository;
  /** INVENTORY_RESERVED -> PAYMENT_PENDING before charging, and expiry cancellation. */
  readonly claims: PaymentClaimRepository;
  readonly gateway: PaymentGateway;
  readonly settings: WorkerSettings;
  readonly log: Logger;
  readonly now?: () => Date;
}

/**
 * Payment step of the order saga. Consumes ORDER_CREATED:
 *   1. claims the order (INVENTORY_RESERVED -> PAYMENT_PENDING), refused after the reservation
 *      deadline, in which case it cancels the expired reservation itself;
 *   2. charges with a key stable per order;
 *   3. records the outcome in one transaction from PAYMENT_PENDING (src/repositories/saga.ts).
 * A redelivery for an order already PAYMENT_PENDING resumes at step 2 with the same key: the
 * provider replays the original outcome, or refuses a voided key, so it never charges twice.
 * A message is deleted only after its outcome is committed (or found already committed).
 */
export class PaymentWorker {
  private stopping = false;

  constructor(private readonly deps: PaymentWorkerDeps) {}

  /**
   * Asks run() to stop once the current receive and its batch finish, so shutdown never leaves a
   * message between its charge and its outcome write.
   */
  stop(): void {
    this.stopping = true;
  }

  /**
   * Long-polls until stop(); the in-flight receive and its batch complete before returning.
   * A failed receive is logged and retried after 1 s.
   */
  async run(): Promise<void> {
    while (!this.stopping) {
      try {
        await this.pollOnce();
      } catch (err) {
        this.deps.log.error({ err }, 'receive failed; backing off');
        await new Promise((r) => setTimeout(r, 1_000));
      }
    }
    this.deps.log.info('worker stopped');
  }

  /**
   * One receive + processing of the received batch. Returns the outcome per message.
   * Messages are handled concurrently, and each is deleted only after its own outcome is committed.
   */
  async pollOnce(waitTimeSeconds = this.deps.settings.waitTimeSeconds): Promise<MessageOutcome[]> {
    const out = await this.deps.sqs.send(
      new ReceiveMessageCommand({
        QueueUrl: this.deps.queueUrl,
        MaxNumberOfMessages: this.deps.settings.maxMessages,
        WaitTimeSeconds: waitTimeSeconds,
        VisibilityTimeout: this.deps.settings.visibilityTimeoutSeconds,
        MessageSystemAttributeNames: ['ApproximateReceiveCount'],
      }),
    );
    return Promise.all((out.Messages ?? []).map((m) => this.handleWithHeartbeat(m)));
  }

  /**
   * Handles one message while extending its visibility timeout, up to maxProcessingSeconds, so
   * SQS does not hand it to another worker mid-charge but does release a stuck one.
   */
  private async handleWithHeartbeat(message: Message): Promise<MessageOutcome> {
    const { visibilityTimeoutSeconds, maxProcessingSeconds } = this.deps.settings;
    const started = Date.now();
    // Extend visibility while work is in flight, at most up to maxProcessingSeconds, so a slow
    // gateway call is not redelivered to another worker mid-flight, but a stuck one eventually is.
    const heartbeat = setInterval(
      () => {
        if (Date.now() - started > maxProcessingSeconds * 1000) return clearInterval(heartbeat);
        this.changeVisibility(message, visibilityTimeoutSeconds).catch(() => undefined);
      },
      Math.max(1, Math.floor(visibilityTimeoutSeconds / 2)) * 1000,
    );
    try {
      return await this.handle(message);
    } finally {
      clearInterval(heartbeat);
    }
  }

  /**
   * Handles one message and settles it on the queue: deletes it for an ack outcome, shortens its
   * visibility for a retry, and otherwise leaves it for redelivery and, eventually, the DLQ.
   */
  async handle(message: Message): Promise<MessageOutcome> {
    const receiveCount = Number(message.Attributes?.ApproximateReceiveCount ?? '1');
    const parsed = parseMessageBody(message.Body);
    if (!parsed.ok) {
      this.deps.log.warn(
        { messageId: message.MessageId, receiveCount, eventId: parsed.eventId, orderId: parsed.orderId, reason: parsed.reason },
        'invalid message left for redrive to the DLQ',
      );
      return 'invalid';
    }
    const { event } = parsed;
    const log = this.deps.log.child({ eventId: event.eventId, orderId: event.orderId, receiveCount });
    const outcome = await this.process(event, receiveCount, log).catch((err: unknown) => {
      log.error({ err }, 'event processing failed; message will be redelivered');
      return 'failed' as const;
    });
    if (outcome === 'retry') {
      await this.changeVisibility(message, this.deps.settings.retryDelaySeconds).catch((err: unknown) =>
        log.warn({ err }, 'could not shorten visibility; redelivery after the full timeout'),
      );
    }
    if (ACK.has(outcome)) await this.ack(message, log);
    log.info({ outcome }, 'event handled');
    return outcome;
  }

  /**
   * Runs the saga step for one event: dedupe, claim, charge, then record the outcome atomically.
   * The returned outcome is 'paid' or 'cancelled' only once that outcome is committed.
   */
  private async process(envelope: OrderEventEnvelope, receiveCount: number, log: Logger): Promise<MessageOutcome> {
    // ORDER_CANCELLED is published to order-lifecycle-events; one that reaches this queue (e.g. from
    // an older relay during a rollout) is valid but not ours: acknowledge it, never dead-letter it.
    if (envelope.eventType !== 'ORDER_CREATED') {
      log.info({ eventType: envelope.eventType }, 'event is not for the payment worker; acknowledging');
      return 'ignored';
    }
    const event: OrderCreatedEnvelope = envelope;

    // 1. Duplicate delivery: never call the gateway or write again.
    if ((await this.deps.saga.getProcessed(event.eventId)) !== undefined) return 'duplicate';

    // 2. The persisted order is the source of truth for amount, customer and lines.
    const claimed = await this.claimOrResume(event.orderId, log);
    if (typeof claimed === 'string') return claimed;
    const order = claimed;

    // 3. Charge with a key stable per order: a retry after "charged but not recorded" replays.
    let decision: SagaDecision;
    try {
      const result = await this.deps.gateway.charge({
        idempotencyKey: paymentIdempotencyKey(order.orderId),
        orderId: order.orderId,
        customerId: order.customerId,
        amountCents: order.totalAmountCents,
        deliveryAttempt: receiveCount,
      });
      decision =
        result.status === 'approved'
          ? { outcome: 'PAID', paymentReference: result.reference }
          : { outcome: 'CANCELLED', cancelReason: result.reason };
    } catch (err) {
      if (err instanceof TransientPaymentError) {
        log.warn({ err: err.message }, 'transient payment failure; will retry');
        return 'retry';
      }
      throw err;
    }

    // 4. Record the outcome atomically.
    const step = {
      order,
      eventId: event.eventId,
      eventType: event.eventType,
      decision,
      now: this.isoNow(),
    };
    try {
      await this.deps.saga.apply(step);
    } catch (err) {
      if (err instanceof EventAlreadyProcessedError) return 'duplicate';
      if (err instanceof OrderStateConflictError) {
        log.warn('order changed state concurrently; acknowledging');
        return 'stale';
      }
      if (err instanceof AmbiguousWriteError) {
        // Delete only if we can see the outcome committed.
        const processed = await this.deps.saga.getProcessed(event.eventId).catch(() => undefined);
        if (processed !== undefined) return processed.outcome === 'PAID' ? 'paid' : 'cancelled';
        log.warn({ err }, 'saga write outcome unknown; leaving the message for redelivery');
        return 'failed';
      }
      if (err instanceof InventoryContentionError) {
        log.warn({ err }, 'saga write contention; leaving the message for redelivery');
        return 'failed';
      }
      throw err;
    }
    if (decision.outcome === 'PAID') {
      log.info({ paymentReference: decision.paymentReference }, 'order paid');
      return 'paid';
    }
    log.info({ cancelReason: decision.cancelReason }, 'payment declined; order cancelled and stock released');
    return 'cancelled';
  }

  /**
   * Returns the order once it is PAYMENT_PENDING (claimed now, or claimed by an earlier delivery),
   * or the outcome to report when there is nothing to charge. It never returns an order that is not
   * PAYMENT_PENDING, and never claims one past its reservation deadline: it cancels that one instead.
   */
  private async claimOrResume(orderId: string, log: Logger): Promise<Order | MessageOutcome> {
    // Each pass either returns or observes a status change; three passes cover
    // reserved -> (another worker claims) -> pending.
    for (let pass = 0; pass < 3; pass++) {
      const order = await this.deps.orders.get(orderId, { consistent: true });
      if (order === undefined) {
        log.error({ reconcile: true }, 'event refers to a missing order');
        return 'failed';
      }
      if (order.status === 'PAYMENT_PENDING') {
        // Not stale: an earlier delivery claimed it and its outcome is not recorded yet.
        if (pass === 0) log.info('order already PAYMENT_PENDING; resuming with the original payment key');
        return order;
      }
      if (order.status !== 'INVENTORY_RESERVED') {
        log.warn({ status: order.status }, 'order is not awaiting payment; acknowledging');
        return 'stale';
      }
      const now = this.isoNow();
      if ((await this.deps.claims.claim(order, now)) === 'applied') return { ...order, status: 'PAYMENT_PENDING' };
      // Refused: the reservation expired, or another component moved the order first.
      if ((await this.deps.claims.cancelExpired(order, now)) === 'applied') {
        log.info('reservation expired before payment; order cancelled and stock released');
        return 'expired';
      }
    }
    log.warn('order kept changing state; leaving the message for redelivery');
    return 'failed';
  }

  /** The current time as an ISO string, from the injected clock if there is one. */
  private isoNow(): string {
    return (this.deps.now?.() ?? new Date()).toISOString();
  }

  /** Acknowledge the message after the outcome commits or when the event is safe to ignore. */
  private async ack(message: Message, log: Logger): Promise<void> {
    try {
      await this.deps.sqs.send(
        new DeleteMessageCommand({ QueueUrl: this.deps.queueUrl, ReceiptHandle: message.ReceiptHandle }),
      );
    } catch (err) {
      // The outcome is committed; a redelivery is recognized as a duplicate.
      log.warn({ err }, 'delete failed; the message will be redelivered and deduplicated');
    }
  }

  /** Sets how long until SQS may deliver the message again: a heartbeat extension or a retry delay. */
  private changeVisibility(message: Message, seconds: number) {
    return this.deps.sqs.send(
      new ChangeMessageVisibilityCommand({
        QueueUrl: this.deps.queueUrl,
        ReceiptHandle: message.ReceiptHandle,
        VisibilityTimeout: seconds,
      }),
    );
  }
}
