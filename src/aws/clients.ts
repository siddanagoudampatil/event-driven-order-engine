/**
 * AWS SDK client construction for DynamoDB and SQS, with LocalStack endpoint and credential
 * handling.
 */

import { DynamoDBClient, type DynamoDBClientConfig } from '@aws-sdk/client-dynamodb';
import { DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb';
import { GetQueueUrlCommand, SQSClient } from '@aws-sdk/client-sqs';
import type { AppConfig } from '#src/config';

/**
 * Two Document Clients share one configuration but differ in retry policy:
 *
 * - `doc` (SDK default retries): reads, and conditional updates whose replay is harmless
 *   (a replay after success fails its condition, which the caller treats as "already done").
 *
 * - `docNoRetry` (maxAttempts: 1): every TransactWriteItems. Retries are owned by
 *   executeTransaction (src/repositories/transactions.ts), which resends the identical request
 *   (same ClientRequestToken) only for conflicts and throttling, with bounded jittered backoff.
 *   A timeout is never retried blindly: it surfaces as an ambiguous outcome that the caller
 *   resolves with a strongly consistent read.
 */
export interface DynamoClients {
  readonly doc: DynamoDBDocumentClient;
  readonly docNoRetry: DynamoDBDocumentClient;
  /** Closes both underlying clients. */
  destroy(): void;
}

/**
 * The shared DynamoDB client settings: region, endpoint, timeouts and, for LocalStack only, dummy
 * credentials.
 */
export function buildDynamoClientConfig(config: AppConfig): DynamoDBClientConfig {
  const base: DynamoDBClientConfig = {
    region: config.region,
    // connectionTimeout: the SDK (@smithy/node-http-handler) starts this timer when the request is
    // issued, before the agent assigns a socket. With the default pool (keep-alive, 50 sockets per
    // client), a burst queues inside the client, and that queue wait counts against this limit.
    // 3 s turned queue wait into spurious connection errors on a GitHub runner (a 500-request burst
    // took 4.5 s), so the default is 10 s and DYNAMODB_CONNECTION_TIMEOUT_MS overrides it. The pool
    // stays at 50: more sockets made LocalStack drop connections, which surfaces as ambiguous writes.
    requestHandler: {
      connectionTimeout: config.dynamoConnectionTimeoutMs,
      requestTimeout: config.dynamoRequestTimeoutMs,
    },
  };
  if (config.endpoint !== undefined) base.endpoint = config.endpoint;
  // Dummy credentials only for a recognized local LocalStack endpoint; otherwise the SDK's
  // default credential provider chain (env vars, shared config/SSO, instance/task role).
  if (config.isLocalStack) base.credentials = { accessKeyId: 'test', secretAccessKey: 'test' };
  return base;
}

const translateConfig = {
  marshallOptions: { removeUndefinedValues: true },
} as const;

/** Builds the retrying and non-retrying Document Clients described on DynamoClients. */
export function createDynamoClients(config: AppConfig): DynamoClients {
  const base = buildDynamoClientConfig(config);
  const raw = new DynamoDBClient(base);
  const rawNoRetry = new DynamoDBClient({ ...base, maxAttempts: 1 });
  return {
    doc: DynamoDBDocumentClient.from(raw, translateConfig),
    docNoRetry: DynamoDBDocumentClient.from(rawNoRetry, translateConfig),
    /** Closes both underlying clients and their sockets. */
    destroy() {
      raw.destroy();
      rawNoRetry.destroy();
    },
  };
}

/**
 * SQS client with the same endpoint/credential rules as DynamoDB. The request timeout must exceed
 * the worker's long-poll wait (enforced in src/config.ts). Default SDK retries are safe here:
 * SendMessageBatch duplicates are absorbed by the idempotent consumer, and Delete/ChangeVisibility
 * are idempotent.
 */
export function createSqsClient(config: AppConfig): SQSClient {
  const dynamo = buildDynamoClientConfig(config);
  return new SQSClient({
    region: config.region,
    requestHandler: { connectionTimeout: 3_000, requestTimeout: config.sqsRequestTimeoutMs },
    ...(dynamo.endpoint !== undefined ? { endpoint: dynamo.endpoint } : {}),
    ...(dynamo.credentials !== undefined ? { credentials: dynamo.credentials } : {}),
  });
}

/** Looks up a queue's URL by name, failing if the queue does not exist. */
export async function resolveQueueUrl(sqs: SQSClient, queueName: string): Promise<string> {
  const out = await sqs.send(new GetQueueUrlCommand({ QueueName: queueName }));
  if (out.QueueUrl === undefined) throw new Error(`Queue ${queueName} not found`);
  return out.QueueUrl;
}
