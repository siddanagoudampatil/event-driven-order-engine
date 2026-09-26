import { z } from 'zod';

export const OrderStatusSchema = z.enum([
  'PENDING',
  'INVENTORY_RESERVED',
  'INVENTORY_FAILED',
  'PAID',
  'COMPLETED',
  'CANCELLED',
]);
export type OrderStatus = z.infer<typeof OrderStatusSchema>;

export const OrderItemSchema = z.object({
  productId: z.string().min(1, 'Product identifier is required'),
  quantity: z.number().int().positive('Quantity must be an integer greater than zero'),
  unitPrice: z.number().positive('Unit price must be greater than zero'),
});
export type OrderItem = z.infer<typeof OrderItemSchema>;

/**
 * Architectural Note: Persisted order entity in DynamoDB.
 * Partition Key: orderId (String, e.g. UUIDv4 / ULID) ensures uniform hash distribution across storage nodes.
 * Timestamps are stored as ISO 8601 UTC strings to preserve lexicographical sortability without DynamoDB native date types.
 */
export const OrderSchema = z.object({
  orderId: z.string().min(1),
  customerId: z.string().min(1),
  items: z.array(OrderItemSchema).min(1, 'Order must contain at least one line item'),
  totalAmount: z.number().positive('Total amount must be greater than zero'),
  status: OrderStatusSchema,
  createdAt: z.string().datetime({ message: 'Must be ISO 8601 UTC timestamp' }),
  updatedAt: z.string().datetime({ message: 'Must be ISO 8601 UTC timestamp' }),
  idempotencyKey: z.string().min(1).optional(),
});
export type Order = z.infer<typeof OrderSchema>;

/**
 * Architectural Note: Ingress payload for order creation.
 * Server retains full control over orderId, status transitions, pricing calculations, and timestamps
 * to prevent client tampering and race-condition pricing manipulation.
 */
export const CreateOrderItemInputSchema = z.object({
  productId: z.string().min(1, 'Product identifier is required'),
  quantity: z.number().int().positive('Quantity must be an integer greater than zero'),
});
export type CreateOrderItemInput = z.infer<typeof CreateOrderItemInputSchema>;

export const CreateOrderInputSchema = z.object({
  customerId: z.string().min(1, 'Customer identifier is required'),
  items: z.array(CreateOrderItemInputSchema).min(1, 'At least one item is required'),
  idempotencyKey: z.string().min(1).optional(),
});
export type CreateOrderInput = z.infer<typeof CreateOrderInputSchema>;

/**
 * Architectural Note: Persisted inventory entity in DynamoDB.
 * Partition Key: productId (String).
 * The `version` attribute supports optimistic locking via DynamoDB Conditional Expressions
 * (attribute_not_exists(version) OR version = :currentVersion) to eliminate oversell anomalies under high concurrency.
 */
export const InventorySchema = z.object({
  productId: z.string().min(1),
  stock: z.number().int().nonnegative('Stock level cannot be negative'),
  reserved: z.number().int().nonnegative('Reserved units cannot be negative'),
  price: z.number().positive('Price must be greater than zero'),
  version: z.number().int().nonnegative().optional(),
  updatedAt: z.string().datetime({ message: 'Must be ISO 8601 UTC timestamp' }),
});
export type Inventory = z.infer<typeof InventorySchema>;

export const UpdateInventoryInputSchema = z.object({
  productId: z.string().min(1),
  stockDelta: z.number().int(),
  reason: z.enum(['RESTOCK', 'ORDER_RESERVED', 'ORDER_RELEASED', 'ADJUSTMENT']),
});
export type UpdateInventoryInput = z.infer<typeof UpdateInventoryInputSchema>;

/**
 * Architectural Note: Contract for event payloads traversing SQS (order-events-queue).
 * Strict envelopes ensure consumer decoupling and enable safe message replay/dead-lettering.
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
