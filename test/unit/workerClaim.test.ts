/**
 * Unit tests that the payment worker claims an order before charging, and how it handles a refused
 * or lost claim.
 */

import type { Message, SQSClient } from '@aws-sdk/client-sqs';
import { DeleteMessageCommand } from '@aws-sdk/client-sqs';
import { describe, expect, it, vi } from 'vitest';
import { orderCancelledOutboxRecord, orderCreatedOutboxRecord, toEnvelope } from '#src/domain/events';
import { createLogger } from '#src/logger';
import { SimulatedPaymentGateway } from '#src/payments/paymentGateway';
import type { PaymentClaimRepository, TransitionResult } from '#src/repositories/orderTransitions';
import type { SagaStep } from '#src/repositories/saga';
import type { Order, OrderStatus } from '#src/types';
import { PaymentWorker } from '#src/worker/paymentWorker';

const ORDER: Order = {
  orderId: '11111111-1111-4111-8111-000000000001',
  customerId: 'cust',
  items: [{ productId: 'P', quantity: 1, unitPriceCents: 100 }],
  totalAmountCents: 100,
  status: 'INVENTORY_RESERVED',
  createdAt: '2026-01-01T00:00:00.000Z',
  updatedAt: '2026-01-01T00:00:00.000Z',
};
const created = toEnvelope(orderCreatedOutboxRecord(ORDER, '22222222-2222-4222-8222-000000000001', 1));

/** `statuses`: what each consistent read of the order returns, in order (the last one repeats). */
function setup(statuses: OrderStatus[], claims: Partial<PaymentClaimRepository> = {}) {
  const sent: object[] = [];
  let reads = 0;
  const gateway = new SimulatedPaymentGateway(1_000_000);
  const applied: SagaStep[] = [];
  const claim = vi.fn<PaymentClaimRepository['claim']>(async (): Promise<TransitionResult> => 'applied');
  const cancelExpired = vi.fn<PaymentClaimRepository['cancelExpired']>(async (): Promise<TransitionResult> => 'conflict');
  const worker = new PaymentWorker({
    sqs: { send: async (cmd: object) => void sent.push(cmd) } as unknown as SQSClient,
    queueUrl: 'q',
    orders: { get: async () => ({ ...ORDER, status: statuses[Math.min(reads++, statuses.length - 1)] ?? 'CANCELLED' }) },
    saga: { getProcessed: async () => undefined, apply: async (step) => void applied.push(step) },
    claims: { claim, cancelExpired, ...claims },
    gateway,
    settings: { waitTimeSeconds: 0, maxMessages: 10, visibilityTimeoutSeconds: 30, retryDelaySeconds: 3, maxProcessingSeconds: 60 },
    log: createLogger('silent'),
  });
  /** An SQS message carrying `body`, with the given receive count. */
  const message = (body: unknown = created, receiveCount = 1): Message => ({
    MessageId: 'm',
    ReceiptHandle: 'rh',
    Body: JSON.stringify(body),
    Attributes: { ApproximateReceiveCount: String(receiveCount) },
  });
  /** How many DeleteMessage calls the worker made. */
  const deletes = () => sent.filter((c) => c instanceof DeleteMessageCommand).length;
  return { worker, gateway, applied, claim, cancelExpired, message, deletes };
}

describe('PaymentWorker: claim before charging', () => {
  it('claims INVENTORY_RESERVED, then charges and records the outcome from PAYMENT_PENDING', async () => {
    const f = setup(['INVENTORY_RESERVED']);
    expect(await f.worker.handle(f.message())).toBe('paid');
    expect(f.claim).toHaveBeenCalledTimes(1);
    expect(f.applied[0]?.order.status).toBe('PAYMENT_PENDING');
    expect(f.gateway.calls).toHaveLength(1);
  });

  it('redelivery for an order already PAYMENT_PENDING resumes with the original key (not stale)', async () => {
    const f = setup(['PAYMENT_PENDING']);
    expect(await f.worker.handle(f.message(created, 4))).toBe('paid');
    expect(f.claim).not.toHaveBeenCalled();
    expect(f.gateway.calls).toEqual([expect.objectContaining({ idempotencyKey: `order-${ORDER.orderId}`, deliveryAttempt: 4 })]);
    expect(f.deletes()).toBe(1);
  });

  it('claim refused after the deadline: the worker cancels the expired reservation and acks', async () => {
    const f = setup(['INVENTORY_RESERVED'], { claim: async () => 'conflict', cancelExpired: async () => 'applied' });
    expect(await f.worker.handle(f.message())).toBe('expired');
    expect(f.gateway.calls).toHaveLength(0);
    expect(f.deletes()).toBe(1);
  });

  it('claim lost to another worker: re-reads, sees PAYMENT_PENDING and resumes', async () => {
    const f = setup(['INVENTORY_RESERVED', 'PAYMENT_PENDING'], { claim: async () => 'conflict' });
    expect(await f.worker.handle(f.message())).toBe('paid');
    expect(f.gateway.calls).toHaveLength(1);
  });

  it('claim lost to the reconciler: re-reads CANCELLED and acks without charging', async () => {
    const f = setup(['INVENTORY_RESERVED', 'CANCELLED'], { claim: async () => 'conflict' });
    expect(await f.worker.handle(f.message())).toBe('stale');
    expect(f.gateway.calls).toHaveLength(0);
    expect(f.applied).toHaveLength(0);
  });

  it('a late message for a CANCELLED order is acked without charging or writing', async () => {
    const f = setup(['CANCELLED']);
    expect(await f.worker.handle(f.message())).toBe('stale');
    expect(f.claim).not.toHaveBeenCalled();
    expect(f.gateway.calls).toHaveLength(0);
    expect(f.applied).toHaveLength(0);
    expect(f.deletes()).toBe(1);
  });

  it('an ORDER_CANCELLED event is valid but not for this worker: acked, never dead-lettered', async () => {
    const cancelled = toEnvelope(orderCancelledOutboxRecord(ORDER, 'RESERVATION_EXPIRED', '2026-01-01T00:15:00.000Z', 1));
    const f = setup(['CANCELLED']);
    expect(await f.worker.handle(f.message(cancelled))).toBe('ignored');
    expect(f.gateway.calls).toHaveLength(0);
    expect(f.deletes()).toBe(1);
  });
});
