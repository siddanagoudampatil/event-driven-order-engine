/** Entry point for the reconciler process. */

import { createDynamoClients } from '#src/aws/clients';
import { loadConfig } from '#src/config';
import { createLogger } from '#src/logger';
import { DynamoPaymentAttemptStore } from '#src/payments/paymentAttemptStore';
import { SimulatedPaymentGateway } from '#src/payments/paymentGateway';
import { DynamoCandidateSource, Reconciler } from '#src/reconciler/reconciler';
import { DynamoOrderTransitions } from '#src/repositories/orderTransitions';
import { DynamoOrdersRepository } from '#src/repositories/orders';

/** `npm run reconciler`: cancels expired reservations and resolves stuck payments, until signalled. */
async function main(): Promise<void> {
  const config = loadConfig();
  const log = createLogger(config.logLevel).child({ component: 'reconciler' });
  const dynamo = createDynamoClients(config);
  const settings = config.reconciliation;
  const reconciler = new Reconciler({
    candidates: new DynamoCandidateSource(dynamo.doc, config.ordersTable),
    orders: new DynamoOrdersRepository(dynamo, config.ordersTable),
    writer: new DynamoOrderTransitions(
      dynamo,
      { inventory: config.inventoryTable, orders: config.ordersTable, outbox: config.outboxTable },
      {
        paymentPendingTimeoutMs: settings.paymentPendingTimeoutMs,
        reconcileShards: settings.shards,
        outboxPendingShards: config.outboxPendingShards,
      },
      config.txRetry,
    ),
    // The same attempt records the worker writes: outcomes survive restarts of either process.
    gateway: new SimulatedPaymentGateway(config.paymentDeclineAboveCents, {
      store: new DynamoPaymentAttemptStore(dynamo.doc, config.paymentAttemptsTable),
      attemptWindowMs: config.paymentAttemptWindowMs,
    }),
    shards: settings.shards,
    batchSize: settings.batchSize,
    recheckDelayMs: config.paymentAttemptWindowMs,
    log,
  });

  // Graceful shutdown: finish the in-flight pass (its writes are each atomic), then exit.
  for (const signal of ['SIGINT', 'SIGTERM'] as const) {
    process.once(signal, () => {
      log.info({ signal }, 'shutting down after the in-flight pass');
      reconciler.stop();
    });
  }
  log.info({ table: config.ordersTable, ...settings }, 'reconciler started');
  await reconciler.run(settings.intervalMs);
  dynamo.destroy();
}

main().catch((err: unknown) => {
  console.error(err);
  process.exit(1);
});
