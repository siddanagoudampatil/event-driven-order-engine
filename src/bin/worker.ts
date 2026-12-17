/** Entry point for the payment worker process. */

import { createDynamoClients, createSqsClient, resolveQueueUrl } from '#src/aws/clients';
import { loadConfig } from '#src/config';
import { createLogger } from '#src/logger';
import { SimulatedPaymentGateway } from '#src/payments/paymentGateway';
import { DynamoPaymentAttemptStore } from '#src/payments/paymentAttemptStore';
import { DynamoOrderTransitions } from '#src/repositories/orderTransitions';
import { DynamoOrdersRepository } from '#src/repositories/orders';
import { DynamoSagaRepository } from '#src/repositories/saga';
import { PaymentWorker } from '#src/worker/paymentWorker';

/** `npm run worker`: the payment step of the order saga, consuming ORDER_CREATED events. */
async function main(): Promise<void> {
  const config = loadConfig();
  const log = createLogger(config.logLevel).child({ component: 'worker' });
  const dynamo = createDynamoClients(config);
  const sqs = createSqsClient(config);
  const queueUrl = await resolveQueueUrl(sqs, config.orderEventsQueue);
  const worker = new PaymentWorker({
    sqs,
    queueUrl,
    orders: new DynamoOrdersRepository(dynamo, config.ordersTable),
    saga: new DynamoSagaRepository(
      dynamo,
      {
        inventory: config.inventoryTable,
        orders: config.ordersTable,
        processedEvents: config.processedEventsTable,
        outbox: config.outboxTable,
        outboxPendingShards: config.outboxPendingShards,
      },
      config.txRetry,
    ),
    claims: new DynamoOrderTransitions(
      dynamo,
      { inventory: config.inventoryTable, orders: config.ordersTable, outbox: config.outboxTable },
      {
        paymentPendingTimeoutMs: config.reconciliation.paymentPendingTimeoutMs,
        reconcileShards: config.reconciliation.shards,
        outboxPendingShards: config.outboxPendingShards,
      },
      config.txRetry,
    ),
    // Attempts live in DynamoDB, so the reconciler process sees the same outcomes.
    gateway: new SimulatedPaymentGateway(config.paymentDeclineAboveCents, {
      store: new DynamoPaymentAttemptStore(dynamo.doc, config.paymentAttemptsTable),
      attemptWindowMs: config.paymentAttemptWindowMs,
    }),
    settings: config.worker,
    log,
  });

  // Graceful shutdown: let the in-flight long poll return and its batch finish, then exit.
  for (const signal of ['SIGINT', 'SIGTERM'] as const) {
    process.once(signal, () => {
      log.info({ signal, maxWaitSeconds: config.worker.waitTimeSeconds }, 'shutting down after the in-flight batch');
      worker.stop();
    });
  }
  log.info({ queue: config.orderEventsQueue, ...config.worker }, 'worker started');
  await worker.run();
  dynamo.destroy();
  sqs.destroy();
}

main().catch((err: unknown) => {
  console.error(err);
  process.exit(1);
});
