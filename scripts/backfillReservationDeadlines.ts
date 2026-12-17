/**
 * One-off migration for orders created before milestone 3: gives every INVENTORY_RESERVED order
 * without reconciliation keys a reservation deadline (createdAt + RESERVATION_TIMEOUT_MS) and puts
 * it in the ReconcileByDeadline index, so the reconciler can find it. Orders whose deadline has
 * already passed become due immediately; that is the point.
 *
 * It SCANS the Orders table once (paginated). That is acceptable for an administrative migration;
 * the reconciler itself only queries the index. Each update is conditional
 * (`#s = :reserved AND attribute_not_exists(reconcileShard)`), so re-running it, or running it
 * while the worker claims orders, is safe.
 *
 *   npm run backfill:reservation-deadlines -- --dry-run
 *   npm run backfill:reservation-deadlines
 */
import { ScanCommand, UpdateCommand, type DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb';
import { createDynamoClients } from '#src/aws/clients';
import { loadConfig } from '#src/config';
import { reconcileShardFor } from '#src/domain/events';
import { errorName } from '#src/repositories/dynamoErrors';

/** What one backfill run found and changed. */
export interface BackfillResult {
  /** Items the scan returned that matched the filter. */
  readonly matched: number;
  readonly updated: number;
  /** Changed between the scan and the update (claimed, cancelled, or already backfilled). */
  readonly skipped: number;
}

/**
 * Scans Orders and gives each matching order its deadline and index keys; `dryRun` only logs what
 * it would set.
 */
export async function backfillReservationDeadlines(
  doc: DynamoDBDocumentClient,
  ordersTable: string,
  settings: { readonly reservationTimeoutMs: number; readonly shards: number },
  options: { readonly dryRun?: boolean; readonly log?: (line: string) => void } = {},
): Promise<BackfillResult> {
  let matched = 0;
  let updated = 0;
  let skipped = 0;
  let ExclusiveStartKey: Record<string, unknown> | undefined;
  do {
    const page = await doc.send(
      new ScanCommand({
        TableName: ordersTable,
        FilterExpression: '#s = :reserved AND attribute_not_exists(reconcileShard)',
        ExpressionAttributeNames: { '#s': 'status' },
        ExpressionAttributeValues: { ':reserved': 'INVENTORY_RESERVED' },
        ProjectionExpression: 'orderId, createdAt',
        ExclusiveStartKey,
      }),
    );
    for (const item of page.Items ?? []) {
      matched++;
      const orderId = String(item['orderId']);
      const deadline = new Date(new Date(String(item['createdAt'])).getTime() + settings.reservationTimeoutMs).toISOString();
      options.log?.(`${options.dryRun === true ? 'would set' : 'setting'} ${orderId} reservationExpiresAt=${deadline}`);
      if (options.dryRun === true) continue;
      try {
        await doc.send(
          new UpdateCommand({
            TableName: ordersTable,
            Key: { orderId },
            UpdateExpression: 'SET reservationExpiresAt = :deadline, reconcileAt = :deadline, reconcileShard = :shard',
            ConditionExpression: '#s = :reserved AND attribute_not_exists(reconcileShard)',
            ExpressionAttributeNames: { '#s': 'status' },
            ExpressionAttributeValues: {
              ':deadline': deadline,
              ':shard': reconcileShardFor(orderId, settings.shards),
              ':reserved': 'INVENTORY_RESERVED',
            },
          }),
        );
        updated++;
      } catch (err) {
        if (errorName(err) !== 'ConditionalCheckFailedException') throw err;
        skipped++;
      }
    }
    ExclusiveStartKey = page.LastEvaluatedKey;
  } while (ExclusiveStartKey !== undefined);
  return { matched, updated, skipped };
}

/** Runs the backfill against the configured Orders table; `--dry-run` writes nothing. */
async function main(): Promise<void> {
  const config = loadConfig();
  const dryRun = process.argv.includes('--dry-run');
  const clients = createDynamoClients(config);
  try {
    const result = await backfillReservationDeadlines(clients.doc, config.ordersTable, config.reconciliation, {
      dryRun,
      log: (line) => console.log(line),
    });
    console.log(`${dryRun ? 'dry run: ' : ''}${JSON.stringify(result)}`);
  } finally {
    clients.destroy();
  }
}

if (require.main === module) {
  main().catch((err: unknown) => {
    console.error(err);
    process.exit(1);
  });
}
