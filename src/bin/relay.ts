/** Entry point for the outbox relay process. */

import { createDynamoClients, createSqsClient, resolveQueueUrl } from '#src/aws/clients';
import { loadConfig } from '#src/config';
import { createLogger } from '#src/logger';
import { OutboxRelay, SqsMessageSender } from '#src/relay/outboxRelay';

/** `npm run relay`: publishes pending outbox events to the order-events queue until signalled. */
async function main(): Promise<void> {
  const config = loadConfig();
  const log = createLogger(config.logLevel).child({ component: 'relay' });
  const dynamo = createDynamoClients(config);
  const sqs = createSqsClient(config);
  const queueUrl = await resolveQueueUrl(sqs, config.orderEventsQueue);
  const lifecycleQueueUrl = await resolveQueueUrl(sqs, config.orderLifecycleQueue);
  const relay = new OutboxRelay({
    doc: dynamo.doc,
    outboxTable: config.outboxTable,
    shards: config.outboxPendingShards,
    sender: new SqsMessageSender(sqs, queueUrl),
    // The payment worker consumes only ORDER_CREATED; cancellations go to their own queue.
    routes: { ORDER_CANCELLED: new SqsMessageSender(sqs, lifecycleQueueUrl) },
    log,
    pageSize: config.relay.pageSize,
  });

  // Graceful shutdown: finish the in-flight batch (send + clear), then exit.
  for (const signal of ['SIGINT', 'SIGTERM'] as const) {
    process.once(signal, () => {
      log.info({ signal }, 'shutting down after the in-flight batch');
      relay.stop();
    });
  }
  log.info({ queue: config.orderEventsQueue, lifecycleQueue: config.orderLifecycleQueue, table: config.outboxTable, shards: config.outboxPendingShards }, 'relay started');
  await relay.run(config.relay.pollIntervalMs);
  dynamo.destroy();
  sqs.destroy();
}

main().catch((err: unknown) => {
  console.error(err);
  process.exit(1);
});
