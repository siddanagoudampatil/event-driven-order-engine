/**
 * Entry point for the HTTP API: wires the DynamoDB repositories into the Express app and starts
 * listening.
 */

import { createApp } from './app';
import { createDynamoClients } from './aws/clients';
import { loadConfig } from './config';
import { createLogger } from './logger';
import { DynamoIdempotencyRepository } from './repositories/idempotency';
import { DynamoInventoryRepository } from './repositories/inventory';
import { DynamoOrderCreationWriter } from './repositories/orderCreation';
import { DynamoOrdersRepository } from './repositories/orders';

const config = loadConfig();
const logger = createLogger(config.logLevel);
const clients = createDynamoClients(config);

const inventory = new DynamoInventoryRepository(clients, config.inventoryTable);
const app = createApp({
  inventory,
  orders: new DynamoOrdersRepository(clients, config.ordersTable),
  idempotency: new DynamoIdempotencyRepository(clients, config.idempotencyTable),
  writer: new DynamoOrderCreationWriter(
    clients,
    {
      inventory: config.inventoryTable,
      orders: config.ordersTable,
      outbox: config.outboxTable,
      idempotency: config.idempotencyTable,
    },
    config.txRetry,
    (productId) => inventory.getRawItem(productId),
    {
      onRetry: ({ attempt, delayMs, reason }) =>
        logger.debug({ attempt, delayMs, reason }, 'order transaction retry'),
    },
  ),
  outboxPendingShards: config.outboxPendingShards,
  idempotencyTtlSeconds: config.idempotencyTtlSeconds,
  reservationTimeoutMs: config.reconciliation.reservationTimeoutMs,
  reconcileShards: config.reconciliation.shards,
  logger,
});

const server = app.listen(config.port, () => {
  logger.info(
    {
      port: config.port,
      endpoint: config.endpoint ?? 'aws (default endpoints)',
      localStack: config.isLocalStack,
      region: config.region,
      inventoryTable: config.inventoryTable,
      ordersTable: config.ordersTable,
    },
    'order API listening',
  );
});

/**
 * Stops accepting connections, closes the AWS clients and exits once in-flight requests finish.
 * A 10 s timer forces exit if a connection never closes.
 */
function shutdown(signal: string): void {
  logger.info({ signal }, 'shutting down');
  server.close(() => {
    clients.destroy();
    process.exit(0);
  });
  setTimeout(() => process.exit(1), 10_000).unref();
}
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
