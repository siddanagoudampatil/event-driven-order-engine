import { UpdateCommand } from '@aws-sdk/lib-dynamodb';
import { afterAll, beforeAll, describe, expect, inject, it } from 'vitest';
import { burstPostOrders, captureLogger, Harness } from './harness';

/**
 * No-oversell under contention, end to end: 500 concurrent HTTP requests for 1 unit each against
 * 100 units of FLASH-001, through the real Express app, repositories and LocalStack DynamoDB.
 *
 * What this demonstrates: with 5x more demand than supply, exactly `stock` reservations succeed,
 * every other request gets a confirmed 409 naming the product, and the final counters satisfy the
 * invariant with nothing left over. What it does not demonstrate on its own: the counters at every
 * intermediate instant. That property comes from each write being a single guarded atomic update
 * (see src/repositories/inventoryActions.ts), committed in one transaction with the order and its
 * outbox event (src/repositories/orderCreation.ts); this test checks the observable consequences.
 *
 * Diagnostics printed (not asserted): what LocalStack + the SDK return for a failed condition
 * (is the ALL_OLD item image present?), how each 409 was established ('condition-image' vs
 * 'elimination'), and the logged cause of any non-201/409 response, so a regression can be traced
 * instead of guessed at.
 */

/** Socket errors carry `code` directly (or on `cause`); anything else reports its message. */
function networkErrorCode(reason: unknown): string {
  for (const candidate of [reason, reason instanceof Error ? reason.cause : undefined]) {
    if (typeof candidate === 'object' && candidate !== null) {
      const code = (candidate as { code?: unknown }).code;
      if (typeof code === 'string') return code;
    }
  }
  return reason instanceof Error ? reason.message : String(reason);
}

const TOTAL_REQUESTS = 500;
const STOCK = 100;

describe.skipIf(!inject('localstackReachable'))('concurrency: no oversell (LocalStack)', () => {
  const h = new Harness('concurrency');

  beforeAll(async () => {
    await h.createTables();
    await h.seed([{ productId: 'FLASH-001', stock: STOCK, priceCents: 1999 }]);
  });
  afterAll(() => h.destroy());

  it(`${TOTAL_REQUESTS} concurrent requests for 1 unit -> exactly ${STOCK} x 201 and ${TOTAL_REQUESTS - STOCK} x 409`, async () => {
    const seeded = await h.readInventory('FLASH-001');
    expect(seeded).toMatchObject({ stock: STOCK, reserved: 0, available: STOCK });

    // Probe: a guaranteed-to-fail guarded update (asks for more than stock). The condition fails,
    // so nothing is written. Records exactly what the SDK surfaces from LocalStack.
    const probe = await h.clients.docNoRetry
      .send(
        new UpdateCommand({
          TableName: h.inventoryTable,
          Key: { productId: 'FLASH-001' },
          UpdateExpression: 'SET reserved = reserved + :q, available = available - :q',
          ConditionExpression: 'attribute_exists(productId) AND available >= :q',
          ExpressionAttributeValues: { ':q': STOCK + 1 },
          ReturnValuesOnConditionCheckFailure: 'ALL_OLD',
        }),
      )
      .then(
        () => ({ name: 'NO_ERROR', item: undefined }),
        (err: unknown) => ({
          name: err instanceof Error ? err.name : String(err),
          item: (err as { Item?: unknown }).Item,
        }),
      );
    expect(probe.name).toBe('ConditionalCheckFailedException');
    expect(await h.readInventory('FLASH-001')).toMatchObject({ reserved: 0, available: STOCK });

    const { logger, lines } = captureLogger();
    const base = await h.startApp({ logger });
    const bodies = Array.from({ length: TOTAL_REQUESTS }, (_, i) => ({
      customerId: `load-${i}`,
      items: [{ productId: 'FLASH-001', quantity: 1 }],
    }));
    const started = Date.now();
    const settled = await burstPostOrders(h, base, bodies);
    const elapsedMs = Date.now() - started;
    const { maxInFlight } = h.serverStats(base);

    const byStatus = new Map<string, number>();
    const responses = settled.flatMap((r) => (r.status === 'fulfilled' ? [r.value] : []));
    for (const r of settled) {
      const key = r.status === 'fulfilled' ? String(r.value.status) : `network-error:${networkErrorCode(r.reason)}`;
      byStatus.set(key, (byStatus.get(key) ?? 0) + 1);
    }
    const final = await h.readInventory('FLASH-001');
    const created = responses.filter((x) => x.status === 201).map((x) => String(x.body['orderId']));
    const stored = await Promise.all(created.map((id) => h.orders.get(id, { consistent: true })));
    const storedCount = stored.filter((o) => o !== undefined).length;
    // Milestone 2: the order and its ORDER_CREATED outbox record commit in the same transaction.
    const outbox = await h.scanAll(h.tables.outbox);
    const outboxPerOrder = new Map<string, number>();
    for (const r of outbox) outboxPerOrder.set(String(r['orderId']), (outboxPerOrder.get(String(r['orderId'])) ?? 0) + 1);

    const evidence = new Map<string, number>();
    for (const l of lines.filter((x) => x['msg'] === 'insufficient stock')) {
      const k = String(l['evidence']);
      evidence.set(k, (evidence.get(k) ?? 0) + 1);
    }
    const failures = lines.filter((x) => x['level'] === 50 && x['msg'] !== 'request completed');
    console.log(
      [
        '',
        `Concurrency test: ${TOTAL_REQUESTS} concurrent POST /orders for FLASH-001 (stock ${STOCK}) in ${elapsedMs} ms`,
        `  probe (failed condition): ${probe.name}; ALL_OLD item image ${
          probe.item === undefined ? 'ABSENT' : `present: ${JSON.stringify(probe.item)}`
        }`,
        `  peak simultaneous in-flight requests at the server: ${maxInFlight}`,
        ...[...byStatus].sort().map(([status, n]) => `  HTTP ${status}: ${n}`),
        `  409 evidence: ${[...evidence].map(([k, n]) => `${k}=${n}`).join(', ') || 'none logged'}`,
        `  distinct 201 orderIds: ${new Set(created).size}; stored orders (consistent read): ${storedCount}`,
        `  outbox records: ${outbox.length} (orders with exactly one: ${created.filter((id) => outboxPerOrder.get(id) === 1).length})`,
        `  final FLASH-001 (consistent read): stock=${final?.stock} reserved=${final?.reserved} available=${final?.available}`,
        ...failures.slice(0, 5).map((f) => `  error log: ${JSON.stringify(f).slice(0, 600)}`),
        '',
      ].join('\n'),
    );

    // Every request settled with an HTTP response, and only 201 / 409 occurred.
    expect([...byStatus.keys()].filter((k) => k.startsWith('network-error'))).toEqual([]);
    expect([...byStatus.keys()].sort()).toEqual(['201', '409']);
    expect(byStatus.get('201')).toBe(STOCK);
    expect(byStatus.get('409')).toBe(TOTAL_REQUESTS - STOCK);

    for (const r of responses.filter((x) => x.status === 409)) {
      expect(r.body).toEqual({ error: 'INSUFFICIENT_STOCK', productId: 'FLASH-001' });
    }

    // Every 201 is a distinct, committed order for exactly one unit.
    expect(new Set(created).size).toBe(STOCK);
    expect(storedCount).toBe(STOCK);
    expect(stored.every((o) => o?.items.length === 1 && o.items[0]?.quantity === 1)).toBe(true);

    // Each 201 order has exactly one outbox record, and rejected requests wrote none.
    expect(outbox).toHaveLength(STOCK);
    for (const id of created) expect(outboxPerOrder.get(id)).toBe(1);
    expect(outbox.every((r) => r['eventType'] === 'ORDER_CREATED' && typeof r['pendingShard'] === 'string')).toBe(true);

    expect(final).toMatchObject({ stock: STOCK, reserved: STOCK, available: 0 });
  });
});
