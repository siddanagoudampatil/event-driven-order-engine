/**
 * Zod schemas and TypeScript types for orders, inventory, idempotency records and events, plus
 * their size limits.
 */

import { z } from 'zod';

/** DynamoDB TransactWriteItems accepts at most 100 actions. */
export const DYNAMODB_TRANSACTION_ITEM_LIMIT = 100;

/**
 * Upper bound on distinct products in one order. Order creation is one TransactWriteItems with
 * one guarded inventory update per distinct product plus three fixed actions: the order Put,
 * the outbox Put, and (when an Idempotency-Key is sent) the idempotency-record Put. 100 - 3 = 97.
 * The limit is the same with or without a key, so a request's validity never depends on a header.
 */
export const MAX_DISTINCT_PRODUCTS_PER_ORDER = DYNAMODB_TRANSACTION_ITEM_LIMIT - 3;

/**
 * Upper bound on RAW line items in a request body, checked before any line is validated. This is a
 * different limit from MAX_DISTINCT_PRODUCTS_PER_ORDER: duplicate productIds are aggregated after
 * validation, and the distinct-product count is enforced separately (TOO_MANY_ITEMS). It is set to
 * the same value today, so every request that passes it also fits the transaction.
 */
export const MAX_LINE_ITEMS_PER_REQUEST = MAX_DISTINCT_PRODUCTS_PER_ORDER;

/** Missing values keep the short "Required" message; other type errors use the given message. */
const requiredOr = (message?: string) => ({
  error: (issue: { input?: unknown }) => (issue.input === undefined ? 'Required' : message),
});

/**
 * An array whose length is checked BEFORE its elements are validated. If the length is out of
 * range, the result is a single issue and no element is parsed, so an oversized array cannot
 * produce one issue per element.
 */
const boundedArray = <T extends z.ZodType>(
  element: T,
  bounds: { min: number; minMessage?: string; max: number; maxMessage?: string },
) =>
  z
    .array(z.unknown(), requiredOr())
    .min(bounds.min, bounds.minMessage)
    .max(bounds.max, bounds.maxMessage)
    .pipe(z.array(element));

/** A non-negative integer that JavaScript can represent exactly (money in cents, counters). */
const safeNonNegativeInt = (label: string) =>
  z
    .number(requiredOr(`${label} must be a number`))
    // Zod 4's int() accepts only safe integers, so it also reports values beyond
    // Number.MAX_SAFE_INTEGER (as too_big / too_small). One message per case keeps a single issue.
    .int({
      error: (issue) =>
        issue.code === 'too_big'
          ? `${label} exceeds the maximum safe integer`
          : issue.code === 'too_small'
            ? `${label} is below the minimum safe integer`
            : `${label} must be an integer`,
    })
    .nonnegative(`${label} cannot be negative`);

/** A safe integer of at least 1. */
const safePositiveInt = (label: string) =>
  safeNonNegativeInt(label).min(1, `${label} must be an integer greater than zero`);

/**
 * Every order status the schema accepts; src/domain/orderLifecycle.ts defines which transitions are
 * allowed.
 */
export const OrderStatusSchema = z.enum([
  'PENDING',
  'INVENTORY_RESERVED',
  // Claimed by the payment worker before it calls the provider (see src/domain/orderLifecycle.ts).
  'PAYMENT_PENDING',
  'INVENTORY_FAILED',
  'PAID',
  'COMPLETED',
  'CANCELLED',
]);
export type OrderStatus = z.infer<typeof OrderStatusSchema>;

/** A stored order line, with the unit price fixed at creation. */
export const OrderItemSchema = z.strictObject({
  productId: z.string(requiredOr()).min(1, 'Product identifier is required'),
  quantity: safePositiveInt('Quantity'),
  unitPriceCents: safePositiveInt('Unit price (cents)'),
});
export type OrderItem = z.infer<typeof OrderItemSchema>;

/** An ISO 8601 UTC timestamp string. */
const isoTimestamp = () => z.iso.datetime({ error: 'Must be ISO 8601 UTC timestamp' });

/**
 * Persisted order entity in DynamoDB (partition key: orderId, a server-generated UUID).
 * Timestamps are ISO 8601 UTC strings. Money is stored as integer cents to avoid
 * floating-point rounding.
 *
 * `items` is deliberately not length-bounded here: this schema reads stored data, and orders
 * written by milestone 1 may hold up to 100 lines.
 */
export const OrderSchema = z.strictObject({
  orderId: z.uuid(),
  customerId: z.string().min(1),
  items: z.array(OrderItemSchema).min(1, 'Order must contain at least one line item'),
  totalAmountCents: safePositiveInt('Total amount (cents)'),
  status: OrderStatusSchema,
  createdAt: isoTimestamp(),
  updatedAt: isoTimestamp(),
  // Set by the payment step of the saga (worker). Absent on INVENTORY_RESERVED orders and on
  // orders created before milestone 2.
  paidAt: z.iso.datetime().optional(),
  paymentReference: z.string().min(1).optional(),
  cancelledAt: z.iso.datetime().optional(),
  cancelReason: z.string().min(1).optional(),
});
export type Order = z.infer<typeof OrderSchema>;

/**
 * Reconciliation bookkeeping stored on the Orders item but never returned by the API. While an
 * order is INVENTORY_RESERVED or PAYMENT_PENDING it carries `reconcileShard` and `reconcileAt`, the
 * keys of the sparse ReconcileByDeadline index; every move to PAID or CANCELLED removes them.
 * Timestamps are Date.toISOString() values, whose fixed format sorts chronologically, so DynamoDB
 * string comparisons (`reconcileAt <= :now`) compare times.
 * Orders created before milestone 3 have none of these fields until backfilled.
 */
export const OrderReconciliationFieldsSchema = z.strictObject({
  /** createdAt + RESERVATION_TIMEOUT_MS. Fixed at creation. */
  reservationExpiresAt: isoTimestamp().optional(),
  reconcileShard: z.string().regex(/^R#\d+$/).optional(),
  /** When the reconciler should next look at the order. */
  reconcileAt: isoTimestamp().optional(),
  /** Set when the worker claims the order for payment (INVENTORY_RESERVED -> PAYMENT_PENDING). */
  paymentClaimedAt: isoTimestamp().optional(),
});
export type OrderReconciliationFields = z.infer<typeof OrderReconciliationFieldsSchema>;

/** The full Orders item: the API's order plus the reconciliation fields. */
export const OrderRecordSchema = z.strictObject({
  ...OrderSchema.shape,
  ...OrderReconciliationFieldsSchema.shape,
});
export type OrderRecord = z.infer<typeof OrderRecordSchema>;

/** Fields fixed when the order is created; later saga steps never change them. */
export type OrderCreationFields = Pick<
  Order,
  'orderId' | 'customerId' | 'items' | 'totalAmountCents' | 'createdAt'
>;

/**
 * Ingress payload for order creation. Both levels are strict: any field the server owns
 * (orderId, status, prices, totals, timestamps) is rejected with 400 instead of silently ignored.
 * Duplicate productIds are allowed here and aggregated before reservation.
 */
export const CreateOrderItemInputSchema = z.strictObject({
  productId: z.string(requiredOr()).min(1, 'Product identifier is required').max(256),
  quantity: safePositiveInt('Quantity'),
});
export type CreateOrderItemInput = z.infer<typeof CreateOrderItemInputSchema>;

/** The POST /orders request body. */
export const CreateOrderInputSchema = z.strictObject({
  customerId: z.string(requiredOr()).min(1, 'Customer identifier is required').max(256),
  // The raw line count is checked before any line is validated (see boundedArray).
  items: boundedArray(CreateOrderItemInputSchema, {
    min: 1,
    minMessage: 'At least one item is required',
    max: MAX_LINE_ITEMS_PER_REQUEST,
    maxMessage: `At most ${MAX_LINE_ITEMS_PER_REQUEST} line items are allowed`,
  }),
});
export type CreateOrderInput = z.infer<typeof CreateOrderInputSchema>;

/**
 * Persisted inventory entity in DynamoDB (partition key: productId).
 *
 * Invariant, preserved by every reservation and release:
 *   available + reserved = stock,  available >= 0,  reserved >= 0
 *
 * Reservations move units from `available` to `reserved` with a single guarded update
 * (`available >= :q`), so the check and the write happen atomically inside DynamoDB.
 */
export const InventorySchema = z
  .object({
    productId: z.string().min(1),
    stock: safeNonNegativeInt('Stock'),
    reserved: safeNonNegativeInt('Reserved units'),
    available: safeNonNegativeInt('Available units'),
    priceCents: safePositiveInt('Price (cents)'),
    updatedAt: isoTimestamp(),
  })
  .refine((inv) => inv.available + inv.reserved === inv.stock, {
    message: 'Inventory invariant violated: available + reserved must equal stock',
  });
export type Inventory = z.infer<typeof InventorySchema>;

/**
 * Idempotency record (IdempotencyKeys table, partition key keyHash). The raw Idempotency-Key is
 * never stored or logged: keyHash = SHA-256(key). requestHash = SHA-256 of the canonical request.
 * `expiresAtEpochSeconds` is the logical deadline used by the application AND the DynamoDB TTL
 * attribute; TTL deletion is only cleanup and may lag by hours.
 */
export const IdempotencyRecordSchema = z.strictObject({
  keyHash: z.string().regex(/^[0-9a-f]{64}$/),
  requestHash: z.string().regex(/^[0-9a-f]{64}$/),
  orderId: z.uuid(),
  createdAt: z.iso.datetime(),
  expiresAt: z.iso.datetime(),
  expiresAtEpochSeconds: safePositiveInt('expiresAtEpochSeconds'),
});
export type IdempotencyRecord = z.infer<typeof IdempotencyRecordSchema>;

/**
 * Event contract. ORDER_CREATED goes to order-events-queue (the payment worker); ORDER_CANCELLED
 * goes to order-lifecycle-events. Consumers must leave unknown types for redrive rather than guess.
 */
export const ORDER_EVENT_SCHEMA_VERSION = 1;
export const OrderEventTypeSchema = z.enum(['ORDER_CREATED', 'ORDER_CANCELLED']);
export type OrderEventType = z.infer<typeof OrderEventTypeSchema>;

/** The payload of ORDER_CREATED, which the payment worker charges from. */
export const OrderCreatedPayloadSchema = z.strictObject({
  orderId: z.uuid(),
  customerId: z.string().min(1),
  totalAmountCents: safePositiveInt('Total amount (cents)'),
  // Events come only from orders created by milestone 2 or later, which hold at most
  // MAX_DISTINCT_PRODUCTS_PER_ORDER (aggregated) lines. Checked before the lines are validated.
  items: boundedArray(OrderItemSchema, { min: 1, max: MAX_DISTINCT_PRODUCTS_PER_ORDER }),
});
export type OrderCreatedPayload = z.infer<typeof OrderCreatedPayloadSchema>;

/** Emitted in the same transaction that cancels an order and releases its stock. */
export const OrderCancelledPayloadSchema = z.strictObject({
  orderId: z.uuid(),
  customerId: z.string().min(1),
  cancelReason: z.string().min(1),
  cancelledAt: z.iso.datetime(),
  /** The units returned to `available`, one line per product. */
  releasedItems: boundedArray(
    z.strictObject({ productId: z.string().min(1), quantity: safePositiveInt('Quantity') }),
    { min: 1, max: MAX_DISTINCT_PRODUCTS_PER_ORDER },
  ),
});
export type OrderCancelledPayload = z.infer<typeof OrderCancelledPayloadSchema>;

// Fields shared by every event envelope, and the relay bookkeeping kept only on outbox records.
const envelopeFields = {
  eventId: z.uuid(),
  orderId: z.uuid(),
  occurredAt: z.iso.datetime(),
  schemaVersion: z.literal(ORDER_EVENT_SCHEMA_VERSION),
};
const outboxFields = {
  pendingShard: z.string().min(1).optional(),
  publishedAt: z.iso.datetime().optional(),
};
const OrderCreatedEnvelopeSchema = z.strictObject({
  ...envelopeFields,
  eventType: z.literal('ORDER_CREATED'),
  payload: OrderCreatedPayloadSchema,
});
const OrderCancelledEnvelopeSchema = z.strictObject({
  ...envelopeFields,
  eventType: z.literal('ORDER_CANCELLED'),
  payload: OrderCancelledPayloadSchema,
});

/** The SQS message body. Delivery is at-least-once: the same eventId may arrive more than once. */
export const OrderEventEnvelopeSchema = z.discriminatedUnion('eventType', [
  OrderCreatedEnvelopeSchema,
  OrderCancelledEnvelopeSchema,
]);
export type OrderEventEnvelope = z.infer<typeof OrderEventEnvelopeSchema>;
export type OrderCreatedEnvelope = z.infer<typeof OrderCreatedEnvelopeSchema>;

/**
 * Outbox record (Outbox table, partition key eventId). While unpublished it carries
 * `pendingShard`, the partition key of the sparse PendingByShard GSI (sort key occurredAt).
 * The relay removes `pendingShard` (and sets publishedAt) after SQS confirms the send, which
 * drops the record out of the index.
 */
export const OutboxRecordSchema = z.discriminatedUnion('eventType', [
  z.strictObject({ ...OrderCreatedEnvelopeSchema.shape, ...outboxFields }),
  z.strictObject({ ...OrderCancelledEnvelopeSchema.shape, ...outboxFields }),
]);
export type OutboxRecord = z.infer<typeof OutboxRecordSchema>;
