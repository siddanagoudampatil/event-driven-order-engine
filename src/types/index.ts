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

/** A non-negative integer that JavaScript can represent exactly (money in cents, counters). */
const safeNonNegativeInt = (label: string) =>
  z
    .number({ invalid_type_error: `${label} must be a number` })
    .int(`${label} must be an integer`)
    .nonnegative(`${label} cannot be negative`)
    .max(Number.MAX_SAFE_INTEGER, `${label} exceeds the maximum safe integer`);

const safePositiveInt = (label: string) =>
  safeNonNegativeInt(label).min(1, `${label} must be an integer greater than zero`);

export const OrderStatusSchema = z.enum([
  'PENDING',
  'INVENTORY_RESERVED',
  'INVENTORY_FAILED',
  'PAID',
  'COMPLETED',
  'CANCELLED',
]);
export type OrderStatus = z.infer<typeof OrderStatusSchema>;

export const OrderItemSchema = z
  .object({
    productId: z.string().min(1, 'Product identifier is required'),
    quantity: safePositiveInt('Quantity'),
    unitPriceCents: safePositiveInt('Unit price (cents)'),
  })
  .strict();
export type OrderItem = z.infer<typeof OrderItemSchema>;

/**
 * Persisted order entity in DynamoDB (partition key: orderId, a server-generated UUID).
 * Timestamps are ISO 8601 UTC strings. Money is stored as integer cents to avoid
 * floating-point rounding.
 */
export const OrderSchema = z
  .object({
    orderId: z.string().uuid(),
    customerId: z.string().min(1),
    items: z.array(OrderItemSchema).min(1, 'Order must contain at least one line item'),
    totalAmountCents: safePositiveInt('Total amount (cents)'),
    status: OrderStatusSchema,
    createdAt: z.string().datetime({ message: 'Must be ISO 8601 UTC timestamp' }),
    updatedAt: z.string().datetime({ message: 'Must be ISO 8601 UTC timestamp' }),
    // Set by the payment step of the saga (worker). Absent on INVENTORY_RESERVED orders and on
    // orders created before milestone 2.
    paidAt: z.string().datetime().optional(),
    paymentReference: z.string().min(1).optional(),
    cancelledAt: z.string().datetime().optional(),
    cancelReason: z.string().min(1).optional(),
  })
  .strict();
export type Order = z.infer<typeof OrderSchema>;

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
export const CreateOrderItemInputSchema = z
  .object({
    productId: z.string().min(1, 'Product identifier is required').max(256),
    quantity: safePositiveInt('Quantity'),
  })
  .strict();
export type CreateOrderItemInput = z.infer<typeof CreateOrderItemInputSchema>;

export const CreateOrderInputSchema = z
  .object({
    customerId: z.string().min(1, 'Customer identifier is required').max(256),
    items: z
      .array(CreateOrderItemInputSchema)
      .min(1, 'At least one item is required')
      .max(MAX_DISTINCT_PRODUCTS_PER_ORDER, `At most ${MAX_DISTINCT_PRODUCTS_PER_ORDER} line items are allowed`),
  })
  .strict();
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
    updatedAt: z.string().datetime({ message: 'Must be ISO 8601 UTC timestamp' }),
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
export const IdempotencyRecordSchema = z
  .object({
    keyHash: z.string().regex(/^[0-9a-f]{64}$/),
    requestHash: z.string().regex(/^[0-9a-f]{64}$/),
    orderId: z.string().uuid(),
    createdAt: z.string().datetime(),
    expiresAt: z.string().datetime(),
    expiresAtEpochSeconds: safePositiveInt('expiresAtEpochSeconds'),
  })
  .strict();
export type IdempotencyRecord = z.infer<typeof IdempotencyRecordSchema>;

/**
 * Event contract on order-events-queue. Milestone 2 emits only ORDER_CREATED; consumers must
 * leave unknown types for redrive rather than guess.
 */
export const ORDER_EVENT_SCHEMA_VERSION = 1;
export const OrderEventTypeSchema = z.enum(['ORDER_CREATED']);
export type OrderEventType = z.infer<typeof OrderEventTypeSchema>;

export const OrderCreatedPayloadSchema = z
  .object({
    orderId: z.string().uuid(),
    customerId: z.string().min(1),
    totalAmountCents: safePositiveInt('Total amount (cents)'),
    items: z.array(OrderItemSchema).min(1),
  })
  .strict();
export type OrderCreatedPayload = z.infer<typeof OrderCreatedPayloadSchema>;

/** The SQS message body. Delivery is at-least-once: the same eventId may arrive more than once. */
export const OrderEventEnvelopeSchema = z
  .object({
    eventId: z.string().uuid(),
    eventType: OrderEventTypeSchema,
    orderId: z.string().uuid(),
    occurredAt: z.string().datetime(),
    schemaVersion: z.literal(ORDER_EVENT_SCHEMA_VERSION),
    payload: OrderCreatedPayloadSchema,
  })
  .strict();
export type OrderEventEnvelope = z.infer<typeof OrderEventEnvelopeSchema>;

/**
 * Outbox record (Outbox table, partition key eventId). While unpublished it carries
 * `pendingShard`, the partition key of the sparse PendingByShard GSI (sort key occurredAt).
 * The relay removes `pendingShard` (and sets publishedAt) after SQS confirms the send, which
 * drops the record out of the index.
 */
export const OutboxRecordSchema = OrderEventEnvelopeSchema.extend({
  pendingShard: z.string().min(1).optional(),
  publishedAt: z.string().datetime().optional(),
}).strict();
export type OutboxRecord = z.infer<typeof OutboxRecordSchema>;
