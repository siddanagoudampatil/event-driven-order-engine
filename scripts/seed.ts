/**
 * Resets local inventory to known counts. Run it BEFORE serving traffic: it overwrites
 * stock/reserved/available, so running it while orders are in flight would discard their
 * reservations. Refuses to run against anything but a recognized local LocalStack endpoint.
 *
 *   npm run seed
 */
import { createDynamoClients } from '#src/aws/clients';
import { loadConfig } from '#src/config';
import { seedInventory } from './seedData';

/** Seeds the configured Inventory table and prints each product's counters. */
async function main(): Promise<void> {
  const config = loadConfig();
  if (!config.isLocalStack) {
    throw new Error(
      `Refusing to seed: AWS_ENDPOINT (${config.endpoint ?? 'real AWS'}) is not a local LocalStack endpoint.`,
    );
  }
  const clients = createDynamoClients(config);
  try {
    const items = await seedInventory(clients.doc, config.inventoryTable);
    for (const i of items) {
      console.log(
        `seeded ${config.inventoryTable}/${i.productId}: stock=${i.stock} reserved=${i.reserved} available=${i.available} priceCents=${i.priceCents}`,
      );
    }
  } finally {
    clients.destroy();
  }
}

/** A one-line reason for a failed seed, with a hint when LocalStack is not reachable. */
function describeError(err: unknown): string {
  if (!(err instanceof Error)) return String(err);
  // Connection failures surface as an AggregateError with an empty message and a `code`.
  const code = (err as { code?: unknown }).code;
  const detail = err.message || (typeof code === 'string' ? code : err.name);
  return code === 'ECONNREFUSED' ? `${detail}: is LocalStack running? (docker compose up -d)` : detail;
}

main().catch((err: unknown) => {
  console.error(`seed failed: ${describeError(err)}`);
  process.exitCode = 1;
});
