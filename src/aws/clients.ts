import { DynamoDBClient, type DynamoDBClientConfig } from '@aws-sdk/client-dynamodb';
import { DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb';
import type { AppConfig } from '../config';

/**
 * Two Document Clients share one configuration but differ in retry policy:
 *
 * - `doc` (SDK default retries): reads, and TransactWriteItems with an explicit
 *   ClientRequestToken. The SDK resends the same input on retry, so the same token makes a
 *   replayed transaction idempotent (DynamoDB dedupes tokens for 10 minutes).
 *
 * - `docNoRetry` (maxAttempts: 1): single-item UpdateItem (reserve/release) and the order
 *   PutItem. These are not idempotent: if a request times out after DynamoDB applied it,
 *   an automatic replay would decrement stock twice, or turn our own committed PutItem into
 *   a ConditionalCheckFailed. With no automatic retry, a timeout surfaces as an ambiguous
 *   outcome that the caller handles explicitly.
 */
export interface DynamoClients {
  readonly doc: DynamoDBDocumentClient;
  readonly docNoRetry: DynamoDBDocumentClient;
  destroy(): void;
}

export function buildDynamoClientConfig(config: AppConfig): DynamoDBClientConfig {
  const base: DynamoDBClientConfig = {
    region: config.region,
    // Explicit timeouts so a hung call surfaces as an error instead of stalling the request.
    requestHandler: { connectionTimeout: 3_000, requestTimeout: config.dynamoRequestTimeoutMs },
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

export function createDynamoClients(config: AppConfig): DynamoClients {
  const base = buildDynamoClientConfig(config);
  const raw = new DynamoDBClient(base);
  const rawNoRetry = new DynamoDBClient({ ...base, maxAttempts: 1 });
  return {
    doc: DynamoDBDocumentClient.from(raw, translateConfig),
    docNoRetry: DynamoDBDocumentClient.from(rawNoRetry, translateConfig),
    destroy() {
      raw.destroy();
      rawNoRetry.destroy();
    },
  };
}
