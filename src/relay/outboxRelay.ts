/** The outbox relay: moves pending outbox events from DynamoDB to SQS. */

import { SendMessageBatchCommand, type SQSClient } from '@aws-sdk/client-sqs';
import { QueryCommand, UpdateCommand, type DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb';
import { allPendingShards, toEnvelope } from '#src/domain/events';
import type { Logger } from '#src/logger';
import { errorName } from '#src/repositories/dynamoErrors';
import { OutboxRecordSchema, type OrderEventType, type OutboxRecord } from '#src/types';

export const PENDING_INDEX = 'PendingByShard';
export const SQS_BATCH_LIMIT = 10;

/** One message in a SendMessageBatch request. */
export interface BatchEntry {
  /** The eventId: unique within a batch and stable across re-sends. */
  readonly id: string;
  readonly body: string;
  readonly eventType: string;
}

/** Which entries of a batch SQS accepted and which it rejected. */
export interface BatchResult {
  readonly successful: readonly string[];
  readonly failed: ReadonlyArray<{ readonly id: string; readonly code: string; readonly senderFault: boolean }>;
}

/** A destination queue for relayed events; an interface so tests can inject failures. */
export interface MessageSender {
  /** Sends up to 10 entries and reports per-entry success or failure. */
  sendBatch(entries: readonly BatchEntry[]): Promise<BatchResult>;
}

/** MessageSender for one SQS queue. */
export class SqsMessageSender implements MessageSender {
  constructor(
    private readonly sqs: SQSClient,
    private readonly queueUrl: string,
  ) {}

  /**
   * One SendMessageBatch call, with the event type as a message attribute. SQS can accept some
   * entries and reject others, so success is reported per entry.
   */
  async sendBatch(entries: readonly BatchEntry[]): Promise<BatchResult> {
    const out = await this.sqs.send(
      new SendMessageBatchCommand({
        QueueUrl: this.queueUrl,
        Entries: entries.map((e) => ({
          Id: e.id,
          MessageBody: e.body,
          MessageAttributes: { eventType: { DataType: 'String', StringValue: e.eventType } },
        })),
      }),
    );
    return {
      successful: (out.Successful ?? []).flatMap((s) => (s.Id !== undefined ? [s.Id] : [])),
      failed: (out.Failed ?? []).map((f) => ({
        id: f.Id ?? '',
        code: f.Code ?? 'Unknown',
        senderFault: f.SenderFault ?? false,
      })),
    };
  }
}

/** The table, destinations, logger and test hooks a relay is built from. */
export interface OutboxRelayDeps {
  readonly doc: DynamoDBDocumentClient;
  readonly outboxTable: string;
  readonly shards: number;
  /** Destination for events without a route: ORDER_CREATED -> order-events-queue. */
  readonly sender: MessageSender;
  /** Per-type destinations, e.g. ORDER_CANCELLED -> order-lifecycle-events. */
  readonly routes?: Partial<Record<OrderEventType, MessageSender>>;
  readonly log: Logger;
  readonly pageSize: number;
  /** Test hook: runs after a batch is sent and before its pending flags are cleared. */
  readonly afterSend?: (eventIds: readonly string[]) => Promise<void>;
  readonly now?: () => Date;
}

/** How many events one pass published and how many it left pending. */
export interface RelayRunResult {
  readonly published: number;
  readonly failed: number;
}

/**
 * Polling outbox relay. For each pending shard it pages through the sparse PendingByShard index,
 * sends up to 10 events per SendMessageBatch, and clears `pendingShard` only for entries SQS listed
 * as successful, with `attribute_exists(pendingShard)` so a concurrent relay or a stale index read
 * is harmless. Failed entries stay pending and are retried on a later pass.
 *
 * Delivery is at-least-once: a crash between send and clear, or a stale (eventually consistent)
 * index read, re-sends an event with the same eventId. The worker deduplicates on eventId.
 */
export class OutboxRelay {
  private stopping = false;

  constructor(private readonly deps: OutboxRelayDeps) {}

  /**
   * Asks a running loop to stop after the in-flight batch, so shutdown never interrupts a batch
   * between its send and its clear.
   */
  stop(): void {
    this.stopping = true;
  }

  /**
   * One pass over every shard, all pages. Every record read as pending is either published and
   * cleared or left pending for a later pass; none is dropped.
   */
  async runOnce(): Promise<RelayRunResult> {
    let published = 0;
    let failed = 0;
    for (const shard of allPendingShards(this.deps.shards)) {
      let ExclusiveStartKey: Record<string, unknown> | undefined;
      do {
        const page = await this.deps.doc.send(
          new QueryCommand({
            TableName: this.deps.outboxTable,
            IndexName: PENDING_INDEX,
            KeyConditionExpression: 'pendingShard = :s',
            ExpressionAttributeValues: { ':s': shard },
            Limit: this.deps.pageSize,
            ExclusiveStartKey,
          }),
        );
        const records = this.parse(page.Items ?? []);
        for (let i = 0; i < records.length; i += SQS_BATCH_LIMIT) {
          const r = await this.publishBatch(records.slice(i, i + SQS_BATCH_LIMIT));
          published += r.published;
          failed += r.failed;
          if (this.stopping) return { published, failed };
        }
        ExclusiveStartKey = page.LastEvaluatedKey;
      } while (ExclusiveStartKey !== undefined);
    }
    return { published, failed };
  }

  /**
   * Runs until stop(); sleeps `pollIntervalMs` after a pass that published nothing. A failed pass is
   * logged and retried, so a transient DynamoDB or SQS error never stops publishing.
   */
  async run(pollIntervalMs: number): Promise<void> {
    while (!this.stopping) {
      try {
        const r = await this.runOnce();
        if (r.published > 0 || r.failed > 0) this.deps.log.info(r, 'relay pass');
        if (r.published === 0) await this.idle(pollIntervalMs);
      } catch (err) {
        this.deps.log.error({ err }, 'relay pass failed; retrying');
        await this.idle(pollIntervalMs);
      }
    }
    this.deps.log.info('relay stopped');
  }

  /** Sleeps up to `ms` in 100 ms slices, so stop() takes effect quickly. */
  private async idle(ms: number): Promise<void> {
    const until = Date.now() + ms;
    while (!this.stopping && Date.now() < until) {
      await new Promise((r) => setTimeout(r, Math.min(100, until - Date.now())));
    }
  }

  /**
   * Parses outbox items, logging and skipping malformed ones so they stay pending instead of
   * blocking the pass.
   */
  private parse(items: Array<Record<string, unknown>>): OutboxRecord[] {
    const records: OutboxRecord[] = [];
    for (const item of items) {
      const parsed = OutboxRecordSchema.safeParse(item);
      if (parsed.success) records.push(parsed.data);
      else
        this.deps.log.error(
          { eventId: item['eventId'], issues: parsed.error.issues, reconcile: true },
          'malformed outbox record left pending',
        );
    }
    return records;
  }

  /**
   * Sends each record to its event type's destination; one SendMessageBatch per destination.
   * A routed event type (ORDER_CANCELLED) never reaches the payment worker's queue.
   */
  private async publishBatch(records: readonly OutboxRecord[]): Promise<RelayRunResult> {
    const groups = new Map<MessageSender, OutboxRecord[]>();
    for (const r of records) {
      const sender = this.deps.routes?.[r.eventType] ?? this.deps.sender;
      groups.set(sender, [...(groups.get(sender) ?? []), r]);
    }
    let published = 0;
    let failed = 0;
    for (const [sender, group] of groups) {
      const r = await this.publishGroup(sender, group);
      published += r.published;
      failed += r.failed;
    }
    return { published, failed };
  }

  /**
   * Sends records to one destination, then clears `pendingShard` only on the entries SQS accepted.
   * The clear runs after the send, so a crash in between re-sends the event instead of losing it.
   */
  private async publishGroup(sender: MessageSender, records: readonly OutboxRecord[]): Promise<RelayRunResult> {
    const byId = new Map(records.map((r) => [r.eventId, r]));
    const result = await sender.sendBatch(
      records.map((r) => ({ id: r.eventId, body: JSON.stringify(toEnvelope(r)), eventType: r.eventType })),
    );
    await this.deps.afterSend?.(result.successful);

    for (const f of result.failed) {
      this.deps.log.warn(
        { eventId: f.id, orderId: byId.get(f.id)?.orderId, code: f.code, senderFault: f.senderFault },
        'outbox entry not accepted by SQS; left pending',
      );
    }
    const publishedAt = (this.deps.now?.() ?? new Date()).toISOString();
    for (const eventId of result.successful) {
      if (!byId.has(eventId)) continue;
      try {
        await this.deps.doc.send(
          new UpdateCommand({
            TableName: this.deps.outboxTable,
            Key: { eventId },
            UpdateExpression: 'REMOVE pendingShard SET publishedAt = :now',
            ConditionExpression: 'attribute_exists(pendingShard)',
            ExpressionAttributeValues: { ':now': publishedAt },
          }),
        );
      } catch (err) {
        if (errorName(err) === 'ConditionalCheckFailedException') continue; // already cleared
        // The event is in SQS; leaving it pending only causes a duplicate send later.
        this.deps.log.warn({ err, eventId }, 'could not clear pending flag; event may be re-sent');
      }
      this.deps.log.info({ eventId, orderId: byId.get(eventId)?.orderId }, 'event published');
    }
    const published = result.successful.filter((id) => byId.has(id)).length;
    return { published, failed: records.length - published };
  }
}
