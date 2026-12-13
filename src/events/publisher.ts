import type { Order } from '../types';

/**
 * Milestone 2 integration point: emitting ORDER_CREATED to SQS for the async worker.
 *
 * TODO(milestone 2): replace direct publishing with a transactional outbox (write the order and
 * an outbox record in one DynamoDB transaction, relay to SQS) so an order can never be committed
 * without its event, and add client idempotency keys so a retried POST does not reserve twice.
 */
export interface OrderEventsPublisher {
  orderCreated(order: Order): Promise<void>;
}

/** Milestone 1: nothing is published. */
export class NoopOrderEventsPublisher implements OrderEventsPublisher {
  async orderCreated(_order: Order): Promise<void> {
    // Intentionally empty.
  }
}
