import { z } from 'zod';

/**
 * Upper bound on distinct products in one order. DynamoDB TransactWriteItems accepts at most
 * 100 actions, and a multi-product reservation uses one action per distinct product.
 */
export const MAX_DISTINCT_PRODUCTS_PER_ORDER = 100;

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
  })
  .strict();
export type Order = z.infer<typeof OrderSchema>;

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
 * Contract for event payloads traversing SQS (order-events-queue). Not published yet:
 * see OrderEventsPublisher for the milestone 2 integration point.
 */
export const OrderEventTypeSchema = z.enum([
  'ORDER_CREATED',
  'INVENTORY_RESERVED',
  'INVENTORY_RESERVATION_FAILED',
  'ORDER_COMPLETED',
  'ORDER_CANCELLED',
]);
export type OrderEventType = z.infer<typeof OrderEventTypeSchema>;

export const OrderEventSchema = z.object({
  eventId: z.string().uuid(),
  eventType: OrderEventTypeSchema,
  timestamp: z.string().datetime(),
  orderId: z.string().min(1),
  payload: z.record(z.unknown()),
});
export type OrderEvent = z.infer<typeof OrderEventSchema>;
