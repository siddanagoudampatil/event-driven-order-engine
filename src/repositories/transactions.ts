/** Runs DynamoDB transactions with an explicit retry policy and classifies how they failed. */

import { TransactWriteCommand, type DynamoDBDocumentClient, type TransactWriteCommandInput } from '@aws-sdk/lib-dynamodb';
import type { TxRetryPolicy } from '#src/config';
import {
  AmbiguousWriteError,
  DomainError,
  InventoryContentionError,
  WriteRejectedError,
  type WriteOperation,
} from '#src/errors';
import { classifyWriteFailure, errorName } from './dynamoErrors';

/** One entry of TransactionCanceledException.CancellationReasons (Item is a raw AttributeValue map). */
export interface CancellationReasonLike {
  readonly Code?: string | undefined;
  readonly Item?: unknown;
}

/**
 * The transaction was cancelled for a NON-retryable reason (at least one failed condition, or a
 * validation error). Nothing was written. `reasons` is index-aligned with TransactItems, or
 * undefined when DynamoDB returned none; callers map reasons to domain errors by action.
 */
export class TransactionCancelledError extends DomainError {
  readonly code = 'TRANSACTION_CANCELLED';
  constructor(
    readonly reasons: readonly CancellationReasonLike[] | undefined,
    options?: { cause?: unknown },
  ) {
    super(`Transaction cancelled: ${reasons?.map((r) => r.Code ?? 'None').join(',') ?? 'no reasons'}`, options);
  }
}

/** Cancellation codes that mean "nothing failed on its own merits; try again". */
const RETRYABLE_REASON_CODES = new Set(['TransactionConflict', 'ThrottlingError', 'ProvisionedThroughputExceeded']);
/** Whole-request errors where DynamoDB did not apply the transaction and a retry is appropriate. */
const RETRYABLE_ERRORS = new Set([
  'TransactionInProgressException',
  'TransactionConflictException',
  'ProvisionedThroughputExceededException',
  'ThrottlingException',
  'RequestLimitExceeded',
]);

/** How a cancelled transaction should be handled: retried, or surfaced as a definitive cancellation. */
export type TransactionFailure =
  | { readonly kind: 'retryable'; readonly reason: string }
  | { readonly kind: 'cancelled'; readonly error: TransactionCancelledError };

/**
 * Classifies a TransactionCanceledException. Retryable only if every reason is None or a
 * contention/throttling code; any failed condition (or other code) is a definitive cancellation.
 */
export function classifyCancellation(err: unknown, actionCount: number): TransactionFailure {
  const reasons = (err as { CancellationReasons?: CancellationReasonLike[] }).CancellationReasons;
  if (!Array.isArray(reasons) || reasons.length !== actionCount) {
    return { kind: 'cancelled', error: new TransactionCancelledError(undefined, { cause: err }) };
  }
  const codes = reasons.map((r) => r.Code ?? 'None');
  const retryable = codes.filter((c) => RETRYABLE_REASON_CODES.has(c));
  const other = codes.filter((c) => c !== 'None' && !RETRYABLE_REASON_CODES.has(c));
  if (retryable.length > 0 && other.length === 0) {
    return { kind: 'retryable', reason: `cancelled: ${codes.join(',')}` };
  }
  return { kind: 'cancelled', error: new TransactionCancelledError(reasons, { cause: err }) };
}

/** Full-jitter exponential backoff: uniform in [0, min(max, base * 2^(attempt-1))). */
export function backoffDelayMs(attempt: number, policy: TxRetryPolicy, random: () => number): number {
  const ceiling = Math.min(policy.maxDelayMs, policy.baseDelayMs * 2 ** (attempt - 1));
  return Math.floor(random() * ceiling);
}

/** Retry policy, error context and test hooks for one executeTransaction call. */
export interface ExecuteOptions {
  readonly operation: WriteOperation;
  /** For error context only (e.g. product ids). */
  readonly productIds: readonly string[];
  readonly policy: TxRetryPolicy;
  readonly sleep?: (ms: number) => Promise<void>;
  readonly random?: () => number;
  readonly onRetry?: (info: { attempt: number; delayMs: number; reason: string }) => void;
}

/**
 * Executes one logical transaction. The SAME `input` object (same ClientRequestToken, same
 * TransactItems, same ids/timestamps/expiries) is sent on every attempt, so a retry can never
 * become a different write: DynamoDB treats a replay of a committed token as a no-op success and
 * rejects changed parameters with IdempotentParameterMismatch.
 *
 * The client must be the no-retry client: this loop owns the retry policy.
 *
 * Throws: TransactionCancelledError (definitive, nothing written), InventoryContentionError
 * (retry budget exhausted, nothing written), WriteRejectedError (request rejected),
 * AmbiguousWriteError (outcome unknown; caller resolves with a consistent read).
 */
export async function executeTransaction(
  client: DynamoDBDocumentClient,
  input: TransactWriteCommandInput & { ClientRequestToken: string },
  options: ExecuteOptions,
): Promise<{ attempts: number }> {
  const sleep = options.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));
  const random = options.random ?? Math.random;
  const actionCount = input.TransactItems?.length ?? 0;
  let lastReason = 'unknown';
  for (let attempt = 1; attempt <= options.policy.maxAttempts; attempt++) {
    try {
      await client.send(new TransactWriteCommand(input));
      return { attempts: attempt };
    } catch (err) {
      const name = errorName(err);
      if (name === 'TransactionCanceledException') {
        const failure = classifyCancellation(err, actionCount);
        if (failure.kind === 'cancelled') throw failure.error;
        lastReason = failure.reason;
      } else if (name !== undefined && RETRYABLE_ERRORS.has(name)) {
        lastReason = name;
      } else {
        const kind = classifyWriteFailure(err);
        if (kind === 'rejected') {
          throw new WriteRejectedError(options.operation, options.productIds, name ?? 'rejected', { cause: err });
        }
        // 'contention' names are all in RETRYABLE_ERRORS; anything else is ambiguous.
        throw new AmbiguousWriteError(options.operation, options.productIds, { cause: err });
      }
      if (attempt < options.policy.maxAttempts) {
        const delayMs = backoffDelayMs(attempt, options.policy, random);
        options.onRetry?.({ attempt, delayMs, reason: lastReason });
        await sleep(delayMs);
      }
    }
  }
  throw new InventoryContentionError(
    options.productIds,
    `retry budget of ${options.policy.maxAttempts} attempts exhausted (${lastReason})`,
  );
}
