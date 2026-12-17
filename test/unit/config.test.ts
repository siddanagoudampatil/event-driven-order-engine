/**
 * Unit tests for configuration parsing, endpoint and credential selection, and write-failure
 * classification.
 */

import { describe, expect, it } from 'vitest';
import { buildDynamoClientConfig } from '#src/aws/clients';
import { parseConfig } from '#src/config';
import { classifyWriteFailure } from '#src/repositories/dynamoErrors';

describe('config', () => {
  it('defaults to LocalStack and the init-script resource names', () => {
    const c = parseConfig({});
    expect(c).toMatchObject({
      endpoint: 'http://localhost:4566',
      isLocalStack: true,
      region: 'us-east-1',
      inventoryTable: 'Inventory',
      ordersTable: 'Orders',
      orderEventsQueue: 'order-events-queue',
      outboxTable: 'Outbox',
      idempotencyTable: 'IdempotencyKeys',
      processedEventsTable: 'ProcessedEvents',
      orderEventsDlq: 'order-events-dlq',
      idempotencyTtlSeconds: 24 * 3600,
      port: 3000,
    });
    expect(buildDynamoClientConfig(c).credentials).toEqual({ accessKeyId: 'test', secretAccessKey: 'test' });
  });

  it('DYNAMODB_CONNECTION_TIMEOUT_MS defaults to 10 s, is configurable, and reaches the client config', () => {
    const defaults = parseConfig({});
    expect(defaults.dynamoConnectionTimeoutMs).toBe(10_000);
    expect(buildDynamoClientConfig(defaults).requestHandler).toMatchObject({ connectionTimeout: 10_000, requestTimeout: 10_000 });
    const custom = parseConfig({ DYNAMODB_CONNECTION_TIMEOUT_MS: '30000' });
    expect(custom.dynamoConnectionTimeoutMs).toBe(30_000);
    expect(buildDynamoClientConfig(custom).requestHandler).toMatchObject({ connectionTimeout: 30_000 });
    expect(parseConfig({ DYNAMODB_CONNECTION_TIMEOUT_MS: '' }).dynamoConnectionTimeoutMs).toBe(10_000);
    expect(() => parseConfig({ DYNAMODB_CONNECTION_TIMEOUT_MS: '50' })).toThrow(/DYNAMODB_CONNECTION_TIMEOUT_MS/);
  });

  it('rejects a worker long poll that would not fit inside the SQS request timeout', () => {
    expect(() => parseConfig({ WORKER_WAIT_TIME_SECONDS: '20', SQS_REQUEST_TIMEOUT_MS: '20000' })).toThrow(
      /WORKER_WAIT_TIME_SECONDS/,
    );
    expect(parseConfig({ WORKER_WAIT_TIME_SECONDS: '20', SQS_REQUEST_TIMEOUT_MS: '25000' }).worker.waitTimeSeconds).toBe(20);
  });

  it('AWS_ENDPOINT=aws selects real AWS with the default credential chain', () => {
    const c = parseConfig({ AWS_ENDPOINT: 'aws' });
    expect(c.endpoint).toBeUndefined();
    expect(c.isLocalStack).toBe(false);
    const sdk = buildDynamoClientConfig(c);
    expect(sdk.credentials).toBeUndefined();
    expect(sdk.endpoint).toBeUndefined();
  });

  it('never gives dummy credentials to a non-local endpoint', () => {
    const c = parseConfig({ AWS_ENDPOINT: 'https://dynamodb.example.com' });
    expect(c.isLocalStack).toBe(false);
    expect(buildDynamoClientConfig(c).credentials).toBeUndefined();
  });

  it('rejects a malformed endpoint', () => {
    expect(() => parseConfig({ AWS_ENDPOINT: 'not a url' })).toThrow(/AWS_ENDPOINT/);
  });
});

describe('classifyWriteFailure (non-conditional write errors)', () => {
  // Each SDK error name maps to its write-failure kind; unknown names are ambiguous, never "rejected".
  it.each([
    ['ValidationException', 'rejected'],
    ['ResourceNotFoundException', 'rejected'],
    ['ThrottlingException', 'contention'],
    ['ProvisionedThroughputExceededException', 'contention'],
    ['TimeoutError', 'ambiguous'],
    ['InternalServerError', 'ambiguous'],
    ['TransactionInProgressException', 'ambiguous'],
    ['SomethingNew', 'ambiguous'],
  ])('%s -> %s', (name, kind) => {
    expect(classifyWriteFailure(Object.assign(new Error(name), { name }))).toBe(kind);
  });
});
