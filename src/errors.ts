/**
 * Typed domain errors. Callers distinguish outcomes with `instanceof`; the HTTP layer maps
 * them to status codes (see src/app.ts). None of these carry raw AWS errors into responses:
 * the underlying cause is kept on `cause` for logging only.
 */

/** The write paths named in error messages and logs. */
export type WriteOperation = 'createOrder' | 'sagaPayment' | 'publishEvent' | 'reconcileExpiry' | 'reconcilePayment';

/** Base class for expected failures: each carries a stable `code`, and `name` is set to the subclass name. */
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
 * Fix locally by recreating LocalStack and reseeding (see docs/OPERATIONS.md, "Local setup").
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
 * transaction in progress, throttling) that outlasted the bounded retry budget. Safe for the
 * client to retry. Maps to 503.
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
 * The price lookup that runs before the order transaction could not get a connection to DynamoDB
 * within DYNAMODB_CONNECTION_TIMEOUT_MS (see isConnectionNotEstablished). The read was never sent
 * and the transaction never started, so nothing was written. Safe for the client to retry. Maps to
 * 503.
 */
export class InventoryReadUnavailableError extends DomainError {
  readonly code = 'INVENTORY_READ_UNAVAILABLE';
  constructor(
    readonly productIds: readonly string[],
    options?: { cause?: unknown },
  ) {
    super('Inventory price lookup could not connect to DynamoDB', options);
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
 * The order request could not be confirmed. Order creation is one transaction, so nothing partial
 * can be committed: either the attempt is known not to have committed ('not-committed'), or its
 * outcome is still unknown after a strongly consistent read ('unknown', logged with
 * `reconcile: true`). Inventory is never released on this path. The HTTP layer returns a
 * sanitized 500.
 */
export class OrderNotCreatedError extends DomainError {
  readonly code = 'ORDER_NOT_CREATED';
  constructor(
    readonly orderId: string,
    readonly outcome: 'not-committed' | 'unknown',
    options?: { cause?: unknown },
  ) {
    super(`Order ${orderId} was not confirmed (outcome ${outcome})`, options);
  }
}

/** `attribute_not_exists(orderId)` failed: this attempt wrote nothing, but an item has that id. */
export class OrderAlreadyExistsError extends DomainError {
  readonly code = 'ORDER_ALREADY_EXISTS';
  constructor(
    readonly orderId: string,
    options?: { cause?: unknown },
  ) {
    super(`Order ${orderId} already exists`, options);
  }
}

/**
 * The idempotency-record Put failed its condition: another request holds this key and it has not
 * expired. This attempt committed nothing. The service resolves it by reading the winning record.
 */
export class IdempotencyKeyConflictError extends DomainError {
  readonly code = 'IDEMPOTENCY_KEY_CONFLICT';
  constructor(options?: { cause?: unknown }) {
    super('Idempotency key is held by another request', options);
  }
}

/** The Idempotency-Key is active for a request with a different body. Maps to 422. */
export class IdempotencyKeyReusedError extends DomainError {
  readonly code = 'IDEMPOTENCY_KEY_REUSED';
  constructor() {
    super('Idempotency-Key was already used with a different request body');
  }
}
