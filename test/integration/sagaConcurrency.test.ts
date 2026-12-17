import { afterAll, beforeAll, describe, expect, inject, it } from 'vitest';
import { toEnvelope } from '#src/domain/events';
import { SimulatedPaymentGateway } from '#src/payments/paymentGateway';
import { OutboxRecordSchema } from '#src/types';
import { burstPostOrders, Harness } from './harness';

/**
 * Concurrency + saga: 500 concurrent POSTs for 100 units, then the relay and the payment worker
 * drain every event with a subset of customers declined. Checkpoints are separate: the whole POST
 * burst is finished and verified before the relay or worker start.
 */

const TOTAL_REQUESTS = 500;
const STOCK = 100;
/** Every fourth request uses a `decline-` customer, which the simulated provider declines. */
const isDecline = (i: number) => i % 4 === 0;

describe.skipIf(!inject('localstackReachable'))('concurrency + payment saga (LocalStack)', () => {
  const h = new Harness('sagaburst');

  beforeAll(async () => {
    await h.createTables();
    await h.createQueues();
    await h.seed([{ productId: 'FLASH-001', stock: STOCK, priceCents: 1999 }]);
  });
  afterAll(() => h.destroy());

  it(`${TOTAL_REQUESTS} requests for ${STOCK} units, then relay + worker: reserved = paid, available = cancelled`, async () => {
    const base = await h.startApp();
    const bodies = Array.from({ length: TOTAL_REQUESTS }, (_, i) => ({
      customerId: isDecline(i) ? `decline-${i}` : `cust-${i}`,
      items: [{ productId: 'FLASH-001', quantity: 1 }],
    }));

    // Checkpoint 1: the POST burst, verified on its own.
    const settled = await burstPostOrders(h, base, bodies);
    const statuses = settled.map((r) => (r.status === 'fulfilled' ? r.value.status : -1));
    expect(statuses.filter((s) => s === 201)).toHaveLength(STOCK);
    expect(statuses.filter((s) => s === 409)).toHaveLength(TOTAL_REQUESTS - STOCK);
    expect(await h.readInventory('FLASH-001')).toMatchObject({ stock: STOCK, reserved: STOCK, available: 0 });
    const orders = await h.scanAll(h.tables.orders);
    expect(orders).toHaveLength(STOCK);
    const expectedCancelled = orders.filter((o) => String(o['customerId']).startsWith('decline-')).length;
    const expectedPaid = STOCK - expectedCancelled;
    expect((await h.scanAll(h.tables.outbox)).filter((r) => r['pendingShard'] !== undefined)).toHaveLength(STOCK);

    // Checkpoint 2: relay + worker.
    const started = Date.now();
    expect(await h.drainRelay()).toBe(STOCK);
    const gateway = new SimulatedPaymentGateway(h.config.paymentDeclineAboveCents);
    const outcomes = await h.drainWorker(h.makeWorker({ gateway }), { timeoutMs: 60_000 });
    const elapsed = Date.now() - started;

    const after = await h.scanAll(h.tables.orders);
    const paid = after.filter((o) => o['status'] === 'PAID').length;
    const cancelled = after.filter((o) => o['status'] === 'CANCELLED').length;
    const inventory = await h.readInventory('FLASH-001');
    console.log(
      `\nSaga burst: ${STOCK} orders (${expectedCancelled} decline- customers) -> PAID ${paid}, CANCELLED ${cancelled}; ` +
        `relay+worker ${elapsed} ms; outcomes ${JSON.stringify(count(outcomes))}; ` +
        `final FLASH-001 stock=${inventory?.stock} reserved=${inventory?.reserved} available=${inventory?.available}`,
    );
    expect(paid).toBe(expectedPaid);
    expect(cancelled).toBe(expectedCancelled);
    expect(expectedCancelled).toBeGreaterThan(0);
    expect(expectedPaid).toBeGreaterThan(0);
    expect(inventory).toMatchObject({ stock: STOCK, reserved: paid, available: cancelled });
    expect(gateway.effects).toBe(STOCK);
    expect(await h.scanAll(h.processedEventsTable)).toHaveLength(STOCK);

    // Duplicate delivery of every ORDER_CREATED event: no counter moves. (Declines also wrote
    // ORDER_CANCELLED records; those go to the lifecycle queue, not to the payment worker.)
    const outbox = (await h.scanAll(h.tables.outbox)).filter((r) => r['eventType'] === 'ORDER_CREATED');
    for (const r of outbox) await h.sendRaw(JSON.stringify(toEnvelope(OutboxRecordSchema.parse(r))));
    const again = await h.drainWorker(h.makeWorker({ gateway }), { timeoutMs: 60_000 });
    expect(again).toHaveLength(STOCK);
    expect(again.every((o) => o === 'duplicate')).toBe(true);
    expect(await h.readInventory('FLASH-001')).toMatchObject({ stock: STOCK, reserved: paid, available: cancelled });
    expect(await h.scanAll(h.processedEventsTable)).toHaveLength(STOCK);
    expect(gateway.effects).toBe(STOCK);
  });
});

/** How many times each value occurs. */
function count(values: readonly string[]): Record<string, number> {
  const out: Record<string, number> = {};
  for (const v of values) out[v] = (out[v] ?? 0) + 1;
  return out;
}
