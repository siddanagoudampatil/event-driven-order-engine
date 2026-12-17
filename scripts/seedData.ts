/**
 * Seed data and the seeding function, shared by `npm run seed` (scripts/seed.ts) and the
 * integration tests (which seed their own isolated tables).
 */
import { PutCommand, type DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb';
import { InventorySchema, type Inventory } from '#src/types';

/** One product to seed: its id, starting stock and price. */
export interface SeedProduct {
  readonly productId: string;
  readonly stock: number;
  readonly priceCents: number;
}

/** The default demo catalogue that `npm run seed` writes. */
export const SEED_PRODUCTS: readonly SeedProduct[] = [
  { productId: 'FLASH-001', stock: 100, priceCents: 1999 },
  { productId: 'WIDGET-002', stock: 50, priceCents: 1250 },
  { productId: 'GADGET-003', stock: 5, priceCents: 4999 },
];

/** Upserts each product with reserved = 0 and available = stock (the invariant's starting point). */
export async function seedInventory(
  doc: DynamoDBDocumentClient,
  tableName: string,
  products: readonly SeedProduct[] = SEED_PRODUCTS,
): Promise<Inventory[]> {
  const now = new Date().toISOString();
  const written: Inventory[] = [];
  for (const p of products) {
    const item = InventorySchema.parse({
      productId: p.productId,
      stock: p.stock,
      reserved: 0,
      available: p.stock,
      priceCents: p.priceCents,
      updatedAt: now,
    });
    await doc.send(new PutCommand({ TableName: tableName, Item: item }));
    written.push(item);
  }
  return written;
}
