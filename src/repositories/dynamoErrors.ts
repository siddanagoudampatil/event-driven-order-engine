/**
 * Classification of AWS SDK errors for WRITE operations.
 *
 * The question is not "was this a 4xx?" but "do we know whether DynamoDB applied the write?".
 * Only errors for which DynamoDB documents that the request was rejected before any write are
 * treated as definite. Everything else (timeouts, connection resets, 5xx, unknown errors) is
 * ambiguous: the request may have been applied before the response was lost.
 *
 * Operation-specific outcomes (ConditionalCheckFailedException, TransactionCanceledException)
 * are handled by the repositories before falling back to these helpers.
 */

/** The `name` of an error-like value, or undefined if it has none. */
export function errorName(err: unknown): string | undefined {
  if (typeof err === 'object' && err !== null && 'name' in err) {
    const name = (err as { name: unknown }).name;
    return typeof name === 'string' ? name : undefined;
  }
  return undefined;
}

/** Rejected before applying anything because of load or throttling: safe for the client to retry. */
const CONTENTION_REJECTIONS = new Set([
  'ProvisionedThroughputExceededException',
  'ThrottlingException',
  'RequestLimitExceeded',
]);

/** Rejected before applying anything: bad request, missing table, auth/config problems. */
const DEFINITE_REJECTIONS = new Set([
  'ValidationException',
  'ResourceNotFoundException',
  'AccessDeniedException',
  'UnrecognizedClientException',
  'InvalidSignatureException',
  'MissingAuthenticationTokenException',
  'IncompleteSignatureException',
  'ItemCollectionSizeLimitExceededException',
  'SerializationException',
]);

export type WriteFailureKind = 'contention' | 'rejected' | 'ambiguous';

/**
 * For errors not already handled per operation. `TransactionInProgressException` and
 * `IdempotentParameterMismatchException` deliberately fall into "ambiguous": the former means
 * a transaction with the same token may still commit; the latter should be impossible with
 * per-operation random tokens, so we don't guess.
 */
export function classifyWriteFailure(err: unknown): WriteFailureKind {
  const name = errorName(err);
  if (name !== undefined && CONTENTION_REJECTIONS.has(name)) return 'contention';
  if (name !== undefined && DEFINITE_REJECTIONS.has(name)) return 'rejected';
  return 'ambiguous';
}

/**
 * Reads a numeric attribute from an item image that may be either a raw DynamoDB AttributeValue
 * map (`{ available: { N: "3" } }`, as returned on exceptions, which the Document Client does not
 * unmarshall) or an already-unmarshalled object. Returns undefined if missing or not a safe integer.
 */
export function readNumberAttribute(image: unknown, attr: string): number | undefined {
  if (typeof image !== 'object' || image === null) return undefined;
  const value: unknown = (image as Record<string, unknown>)[attr];
  let n: number | undefined;
  if (typeof value === 'number') n = value;
  else if (typeof value === 'object' && value !== null && 'N' in value) {
    const raw = (value as { N: unknown }).N;
    if (typeof raw === 'string' && raw.trim() !== '') n = Number(raw);
  }
  return n !== undefined && Number.isSafeInteger(n) ? n : undefined;
}

/**
 * True only for the AWS SDK's connection-establishment timeout (@smithy/node-http-handler): the
 * request never got a connected socket, so it was never sent. Used for the pre-transaction price
 * read only; write-failure classification (classifyWriteFailure) deliberately does not use it.
 */
export function isConnectionNotEstablished(err: unknown): boolean {
  return (
    errorName(err) === 'TimeoutError' &&
    err instanceof Error &&
    err.message.includes('did not establish a connection with the server')
  );
}

/** Whether `image` is a non-empty item image, as returned with a failed condition on an existing item. */
export function hasItemImage(image: unknown): image is Record<string, unknown> {
  return typeof image === 'object' && image !== null && Object.keys(image).length > 0;
}
