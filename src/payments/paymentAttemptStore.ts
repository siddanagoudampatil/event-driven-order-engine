/** Storage for the simulated payment provider's attempts, in memory or in DynamoDB. */

import { GetCommand, PutCommand, UpdateCommand, type DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb';
import { z } from 'zod';
import { errorName } from '#src/repositories/dynamoErrors';

/**
 * The simulated provider's own record of each payment attempt, keyed by the idempotency key. It
 * stands in for the provider's database: the order engine never reads it directly, only through
 * PaymentGateway.charge / lookup / voidAttempt.
 *
 *   (none) --begin--> IN_FLIGHT --finalize--> APPROVED | DECLINED
 *   (none) or IN_FLIGHT older than the attempt window --void--> VOIDED
 *
 * finalize requires IN_FLIGHT and void requires "absent or stale IN_FLIGHT", both as conditional
 * writes, so a void and a late finalize can never both win.
 */
export const PaymentAttemptSchema = z.strictObject({
  idempotencyKey: z.string().min(1),
  state: z.enum(['IN_FLIGHT', 'APPROVED', 'DECLINED', 'VOIDED']),
  startedAt: z.iso.datetime(),
  finishedAt: z.iso.datetime().optional(),
  reference: z.string().min(1).optional(),
  reason: z.string().min(1).optional(),
});
export type PaymentAttempt = z.infer<typeof PaymentAttemptSchema>;

/** The final outcome the provider records for an attempt. */
export type FinalOutcome =
  | { readonly status: 'approved'; readonly reference: string }
  | { readonly status: 'declined'; readonly reason: string };

/** The simulated provider's attempt records, keyed by idempotency key. */
export interface PaymentAttemptStore {
  /** The attempt for `key`, or undefined if none was started. */
  get(key: string): Promise<PaymentAttempt | undefined>;
  /** Creates an IN_FLIGHT attempt if none exists. False if one already exists. */
  begin(key: string, startedAt: string): Promise<boolean>;
  /** Records the outcome if the attempt is still IN_FLIGHT. False if it was voided or finished. */
  finalize(key: string, outcome: FinalOutcome, at: string): Promise<boolean>;
  /** Marks the key VOIDED if there is no attempt, or an IN_FLIGHT one started at or before `staleBefore`. */
  void(key: string, at: string, staleBefore: string): Promise<boolean>;
}

/** One process only: the default for unit tests and in-process integration tests. */
export class InMemoryPaymentAttemptStore implements PaymentAttemptStore {
  private readonly attempts = new Map<string, PaymentAttempt>();

  /** Returns a copy, so callers cannot change the stored attempt. */
  async get(key: string): Promise<PaymentAttempt | undefined> {
    const a = this.attempts.get(key);
    return a === undefined ? undefined : { ...a };
  }

  /** Records an IN_FLIGHT attempt unless the key already has one. */
  async begin(key: string, startedAt: string): Promise<boolean> {
    if (this.attempts.has(key)) return false;
    this.attempts.set(key, { idempotencyKey: key, state: 'IN_FLIGHT', startedAt });
    return true;
  }

  /** Records the outcome only if the attempt is still IN_FLIGHT. */
  async finalize(key: string, outcome: FinalOutcome, at: string): Promise<boolean> {
    const a = this.attempts.get(key);
    if (a?.state !== 'IN_FLIGHT') return false;
    this.attempts.set(key, { ...a, ...finalFields(outcome), finishedAt: at });
    return true;
  }

  /** Voids the key if it has no attempt, or an IN_FLIGHT one that started at or before `staleBefore`. */
  async void(key: string, at: string, staleBefore: string): Promise<boolean> {
    const a = this.attempts.get(key);
    if (a !== undefined && !(a.state === 'IN_FLIGHT' && a.startedAt <= staleBefore)) return false;
    this.attempts.set(key, { idempotencyKey: key, state: 'VOIDED', startedAt: a?.startedAt ?? at, finishedAt: at });
    return true;
  }
}

/** Shared by the worker and reconciler processes, and survives restarts. */
export class DynamoPaymentAttemptStore implements PaymentAttemptStore {
  constructor(
    private readonly doc: DynamoDBDocumentClient,
    private readonly tableName: string,
  ) {}

  /** Strongly consistent read, so the worker and reconciler see each other's latest writes. */
  async get(key: string): Promise<PaymentAttempt | undefined> {
    const out = await this.doc.send(
      new GetCommand({ TableName: this.tableName, Key: { idempotencyKey: key }, ConsistentRead: true }),
    );
    return out.Item === undefined ? undefined : PaymentAttemptSchema.parse(out.Item);
  }

  /** Creates the IN_FLIGHT item with a put conditioned on the key being absent. */
  begin(key: string, startedAt: string): Promise<boolean> {
    const item: PaymentAttempt = { idempotencyKey: key, state: 'IN_FLIGHT', startedAt };
    return conditional(
      this.doc.send(
        new PutCommand({
          TableName: this.tableName,
          Item: item,
          ConditionExpression: 'attribute_not_exists(idempotencyKey)',
        }),
      ),
    );
  }

  /** Writes the outcome with an update conditioned on state IN_FLIGHT, so it cannot overwrite a void. */
  finalize(key: string, outcome: FinalOutcome, at: string): Promise<boolean> {
    const fields = finalFields(outcome);
    const detail = outcome.status === 'approved' ? 'reference' : 'reason';
    return conditional(
      this.doc.send(
        new UpdateCommand({
          TableName: this.tableName,
          Key: { idempotencyKey: key },
          // `reference` is a DynamoDB reserved word, so both names go through placeholders.
          UpdateExpression: 'SET #st = :final, finishedAt = :at, #detail = :detail',
          ConditionExpression: '#st = :inflight',
          ExpressionAttributeNames: { '#st': 'state', '#detail': detail },
          ExpressionAttributeValues: {
            ':final': fields.state,
            ':at': at,
            ':detail': outcome.status === 'approved' ? outcome.reference : outcome.reason,
            ':inflight': 'IN_FLIGHT',
          },
        }),
      ),
    );
  }

  /**
   * Marks the key VOIDED in one conditional update that requires no attempt, or a stale IN_FLIGHT one.
   * Because finalize requires IN_FLIGHT, at most one of the void and a late finalize can succeed.
   */
  void(key: string, at: string, staleBefore: string): Promise<boolean> {
    return conditional(
      this.doc.send(
        new UpdateCommand({
          TableName: this.tableName,
          Key: { idempotencyKey: key },
          UpdateExpression: 'SET #st = :voided, finishedAt = :at, startedAt = if_not_exists(startedAt, :at)',
          ConditionExpression: 'attribute_not_exists(idempotencyKey) OR (#st = :inflight AND startedAt <= :stale)',
          ExpressionAttributeNames: { '#st': 'state' },
          ExpressionAttributeValues: { ':voided': 'VOIDED', ':at': at, ':inflight': 'IN_FLIGHT', ':stale': staleBefore },
        }),
      ),
    );
  }
}

/** The state and detail fields to store for a final outcome. */
function finalFields(outcome: FinalOutcome): Pick<PaymentAttempt, 'state' | 'reference' | 'reason'> {
  return outcome.status === 'approved'
    ? { state: 'APPROVED', reference: outcome.reference }
    : { state: 'DECLINED', reason: outcome.reason };
}

/**
 * Awaits a conditional write: true if it applied, false if its condition failed; other errors are
 * rethrown.
 */
async function conditional(write: Promise<unknown>): Promise<boolean> {
  try {
    await write;
    return true;
  } catch (err) {
    if (errorName(err) === 'ConditionalCheckFailedException') return false;
    throw err;
  }
}
