import { createDynamoClients, createSqsClient, resolveQueueUrl } from '../aws/clients';
import { loadConfig } from '../config';
import { createLogger } from '../logger';
import { OutboxRelay, SqsMessageSender } from '../relay/outboxRelay';

/** `npm run relay`: publishes pending outbox events to the order-events queue until signalled. */
async function main(): Promise<void> {
  const config = loadConfig();
  const log = createLogger(config.logLevel).child({ component: 'relay' });
  const dynamo = createDynamoClients(config);
  const sqs = createSqsClient(config);
  const queueUrl = await resolveQueueUrl(sqs, config.orderEventsQueue);
  const relay = new OutboxRelay({
    doc: dynamo.doc,
    outboxTable: config.outboxTable,
    shards: config.outboxPendingShards,
    sender: new SqsMessageSender(sqs, queueUrl),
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
  log.info({ queue: config.orderEventsQueue, table: config.outboxTable, shards: config.outboxPendingShards }, 'relay started');
  await relay.run(config.relay.pollIntervalMs);
  dynamo.destroy();
  sqs.destroy();
}

main().catch((err: unknown) => {
  console.error(err);
  process.exit(1);
});
