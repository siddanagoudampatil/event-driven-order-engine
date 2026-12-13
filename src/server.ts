import { createApp } from './app';
import { createDynamoClients } from './aws/clients';
import { loadConfig } from './config';
import { NoopOrderEventsPublisher } from './events/publisher';
import { createLogger } from './logger';
import { DynamoInventoryRepository } from './repositories/inventory';
import { DynamoOrdersRepository } from './repositories/orders';

const config = loadConfig();
const logger = createLogger(config.logLevel);
const clients = createDynamoClients(config);

const app = createApp({
  inventory: new DynamoInventoryRepository(clients, config.inventoryTable),
  orders: new DynamoOrdersRepository(clients, config.ordersTable),
  publisher: new NoopOrderEventsPublisher(),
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
