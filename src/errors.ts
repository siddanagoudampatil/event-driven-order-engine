/**
 * Typed domain errors. Callers distinguish outcomes with `instanceof`; the HTTP layer maps
 * them to status codes (see src/app.ts). None of these carry raw AWS errors into responses:
 * the underlying cause is kept on `cause` for logging only.
 */

export type WriteOperation = 'reserve' | 'release' | 'createOrder';

export abstract class DomainError extends Error {
  abstract readonly code: string;
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = new.target.name;
  }
}

/** Confirmed by DynamoDB: the guarded update failed because `available < quantity`. Maps to 409. */
export class InsufficientStockError extends DomainError {
  readonly code = 'INSUFFICIENT_STOCK';
  constructor(
    readonly productId: string,
    readonly requested: number,
    /** How the cause was established: from DynamoDB's failed-condition item image, or by
     *  elimination (the condition failed and a follow-up read shows the item exists and is
     *  well-formed, so the only clause that can have failed is `available >= :q`). */
    readonly evidence: 'condition-image' | 'elimination',
    readonly availableAtFailure?: number,
  ) {
    super(`Insufficient stock for product ${productId}`);
  }
}

/** The product has no inventory record. Maps to 404. */
export class ProductNotFoundError extends DomainError {
  readonly code = 'PRODUCT_NOT_FOUND';
  constructor(readonly productIds: readonly string[]) {
    super(`Unknown product(s): ${productIds.join(', ')}`);
  }
}

/**
 * An inventory record does not match the stock/reserved/available representation (for example,
 * an item written before `available` existed). Never reported as insufficient stock.
 * Fix locally by restarting LocalStack and reseeding (see README).
 */
export class MalformedInventoryError extends DomainError {
  readonly code = 'MALFORMED_INVENTORY';
  constructor(
    readonly productId: string,
    readonly reason: string,
  ) {
    super(`Inventory item ${productId} is malformed: ${reason}`);
  }
}

/** More distinct products than one DynamoDB transaction can hold. Checked before any write. */
export class TooManyItemsError extends DomainError {
  readonly code = 'TOO_MANY_ITEMS';
  constructor(
    readonly distinctProducts: number,
    readonly limit: number,
  ) {
    super(`Order has ${distinctProducts} distinct products; the limit is ${limit}`);
  }
}

/** A quantity sum or money total would exceed Number.MAX_SAFE_INTEGER. */
export class AmountOverflowError extends DomainError {
  readonly code = 'AMOUNT_OVERFLOW';
  constructor(readonly what: 'quantity' | 'total') {
    super(`Order ${what} exceeds the maximum safe integer`);
  }
}

/**
 * The write was definitely NOT applied, because of contention or throttling (transaction conflict,
 * throttling, request limit). Safe for the client to retry. Maps to 503.
 */
export class InventoryContentionError extends DomainError {
  readonly code = 'INVENTORY_CONTENTION';
  constructor(
    readonly productIds: readonly string[],
    reason: string,
    options?: { cause?: unknown },
  ) {
    super(`Inventory write not applied (${reason})`, options);
  }
}

/**
 * The write was definitely NOT applied, but the cause could not be attributed to stock
 * (e.g. a transaction cancellation without usable reasons, a failed condition whose item image
 * shows enough stock, a validation or access error). Never mapped to 409. Maps to 500.
 */
export class WriteRejectedError extends DomainError {
  readonly code = 'WRITE_REJECTED';
  constructor(
    readonly operation: WriteOperation,
    readonly productIds: readonly string[],
    reason: string,
    options?: { cause?: unknown },
  ) {
    super(`${operation} was not applied: ${reason}`, options);
  }
}

/**
 * The outcome of a write is unknown: it may or may not have been applied (timeout, connection
 * reset, 5xx, transaction still in progress). Callers must not assume either outcome.
 */
export class AmbiguousWriteError extends DomainError {
  readonly code = 'AMBIGUOUS_WRITE';
  constructor(
    readonly operation: WriteOperation,
    readonly productIds: readonly string[],
    options?: { cause?: unknown },
  ) {
    super(`Outcome of ${operation} is unknown`, options);
  }
}

/** BatchGet could not return all requested keys after bounded retries. Not a 404. */
export class InventoryLookupIncompleteError extends DomainError {
  readonly code = 'INVENTORY_LOOKUP_INCOMPLETE';
  constructor(readonly productIds: readonly string[]) {
    super(`Inventory lookup incomplete for: ${productIds.join(', ')}`);
  }
}

/**
 * The order request could not be completed and the reservation was handled as logged
 * (released, or retained for reconciliation). The HTTP layer returns a sanitized 500.
 */
export class OrderNotCreatedError extends DomainError {
  readonly code = 'ORDER_NOT_CREATED';
  constructor(
    readonly orderId: string,
    readonly reservation: 'released' | 'retained-for-reconciliation',
    options?: { cause?: unknown },
  ) {
    super(`Order ${orderId} was not created (reservation ${reservation})`, options);
  }
}
