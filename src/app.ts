/**
 * The Express HTTP layer: request validation, the order routes and the mapping from errors to
 * responses.
 */

import { randomUUID } from 'node:crypto';
import express, { type ErrorRequestHandler, type Express, type RequestHandler } from 'express';
import { z } from 'zod';
import {
  AmountOverflowError,
  IdempotencyKeyReusedError,
  InsufficientStockError,
  InventoryContentionError,
  InventoryReadUnavailableError,
  ProductNotFoundError,
  TooManyItemsError,
} from './errors';
import type { Logger } from './logger';
import { IDEMPOTENCY_KEY_PATTERN, type IdempotencyRepository } from './repositories/idempotency';
import type { InventoryRepository } from './repositories/inventory';
import type { OrderCreationWriter } from './repositories/orderCreation';
import type { OrdersRepository } from './repositories/orders';
import { OrderService } from './services/orderService';
import { boundIssues } from './validation';
import { CreateOrderInputSchema } from './types';

// Per-request values that the request-context middleware stores on `res.locals`.
declare global {
  namespace Express {
    interface Locals {
      requestId: string;
      log: Logger;
      orderId?: string;
    }
  }
}

/** The repositories, settings and test hooks the app is built from. */
export interface AppDeps {
  readonly inventory: InventoryRepository;
  readonly orders: OrdersRepository;
  readonly idempotency: IdempotencyRepository;
  readonly writer: OrderCreationWriter;
  readonly outboxPendingShards: number;
  readonly idempotencyTtlSeconds: number;
  /** Reservation deadline and index partitions for new orders (see OrderServiceDeps). */
  readonly reservationTimeoutMs?: number;
  readonly reconcileShards?: number;
  readonly logger: Logger;
  /** Test hooks: deterministic ids/clock. */
  readonly newId?: () => string;
  readonly now?: () => Date;
}

const REQUEST_ID_PATTERN = /^[A-Za-z0-9._-]{1,128}$/;
const OrderIdParamSchema = z.uuid();

/** Builds the Express app without binding a port (src/server.ts listens; tests use port 0). */
export function createApp(deps: AppDeps): Express {
  const app = express();
  app.disable('x-powered-by');
  const service = new OrderService(deps);

  app.use(requestContext(deps.logger));
  app.use(express.json({ limit: '100kb' }));

  // POST /orders: validates the Idempotency-Key and body, then creates the order or replays an earlier one.
  app.post('/orders', async (req, res, next) => {
    const idempotencyKey = req.get('idempotency-key');
    if (idempotencyKey !== undefined && !IDEMPOTENCY_KEY_PATTERN.test(idempotencyKey)) {
      res.status(400).json({
        error: 'INVALID_IDEMPOTENCY_KEY',
        message: 'Idempotency-Key must be 8-128 characters from [A-Za-z0-9._:-]',
      });
      return;
    }
    const parsed = CreateOrderInputSchema.safeParse(req.body);
    if (!parsed.success) {
      // Bounded: at most MAX_RESPONSE_ISSUES issues, each size-capped; issuesOmitted counts the rest.
      const { issues, omitted } = boundIssues(parsed.error.issues);
      res.status(400).json({ error: 'VALIDATION_ERROR', issues, ...(omitted > 0 ? { issuesOmitted: omitted } : {}) });
      return;
    }
    try {
      const { order, outcome } = await service.createOrder(parsed.data, {
        log: res.locals.log,
        ...(idempotencyKey !== undefined ? { idempotencyKey } : {}),
        onOrderId: (orderId) => {
          res.locals.orderId = orderId;
        },
      });
      // 201 when this request created the order; 200 when it replays an earlier one.
      if (outcome === 'replayed') res.setHeader('Idempotent-Replayed', 'true');
      res
        .status(outcome === 'created' ? 201 : 200)
        .location(`/orders/${order.orderId}`)
        .json(order);
    } catch (err) {
      next(err);
    }
  });

  // GET /orders/:id: a strongly consistent read; ids that are not UUIDs get the same 404 as unknown ones.
  app.get('/orders/:id', async (req, res, next) => {
    const id = OrderIdParamSchema.safeParse(req.params.id);
    if (!id.success) {
      res.status(404).json({ error: 'ORDER_NOT_FOUND' });
      return;
    }
    res.locals.orderId = id.data;
    try {
      const order = await deps.orders.get(id.data, { consistent: true });
      if (order === undefined) res.status(404).json({ error: 'ORDER_NOT_FOUND' });
      else res.status(200).json(order);
    } catch (err) {
      next(err);
    }
  });

  app.use((_req, res) => {
    res.status(404).json({ error: 'NOT_FOUND' });
  });
  app.use(errorHandler);
  return app;
}

/**
 * Middleware that gives each request an id (a safe incoming X-Request-Id, or a new UUID) and a
 * child logger, and logs one line with status and duration when the response finishes.
 */
function requestContext(logger: Logger): RequestHandler {
  return (req, res, next) => {
    const incoming = req.get('x-request-id');
    const requestId = incoming !== undefined && REQUEST_ID_PATTERN.test(incoming) ? incoming : randomUUID();
    const started = process.hrtime.bigint();
    res.locals.requestId = requestId;
    res.locals.log = logger.child({ requestId });
    res.setHeader('X-Request-Id', requestId);
    res.on('finish', () => {
      const durationMs = Number(process.hrtime.bigint() - started) / 1e6;
      const fields = {
        method: req.method,
        path: req.path,
        status: res.statusCode,
        durationMs: Math.round(durationMs * 10) / 10,
        ...(res.locals.orderId !== undefined ? { orderId: res.locals.orderId } : {}),
      };
      if (res.statusCode >= 500) res.locals.log.error(fields, 'request completed');
      else res.locals.log.info(fields, 'request completed');
    });
    next();
  };
}

/** Whether `err` came from express.json(), which marks its errors with `type` and `status`. */
function isBodyParserError(err: unknown): err is { type: string; status: number } {
  return (
    typeof err === 'object' &&
    err !== null &&
    typeof (err as { type?: unknown }).type === 'string' &&
    typeof (err as { status?: unknown }).status === 'number'
  );
}

/**
 * Central mapping from errors to sanitized responses. Responses never contain stack traces,
 * AWS error names/messages, or request metadata; details go to the log with the request id.
 */
const errorHandler: ErrorRequestHandler = (err: unknown, _req, res, next) => {
  if (res.headersSent) {
    next(err);
    return;
  }
  const log: Logger = res.locals.log;
  const requestId: string = res.locals.requestId;

  if (isBodyParserError(err)) {
    if (err.type === 'entity.parse.failed') {
      res.status(400).json({ error: 'MALFORMED_JSON' });
      return;
    }
    if (err.type === 'entity.too.large') {
      res.status(413).json({ error: 'PAYLOAD_TOO_LARGE' });
      return;
    }
    if (err.status >= 400 && err.status < 500) {
      res.status(err.status).json({ error: 'BAD_REQUEST' });
      return;
    }
  }
  if (err instanceof InsufficientStockError) {
    log.info({ productId: err.productId, evidence: err.evidence }, 'insufficient stock');
    res.status(409).json({ error: 'INSUFFICIENT_STOCK', productId: err.productId });
    return;
  }
  if (err instanceof IdempotencyKeyReusedError) {
    res.status(422).json({ error: 'IDEMPOTENCY_KEY_REUSED' });
    return;
  }
  if (err instanceof ProductNotFoundError) {
    res.status(404).json({ error: 'PRODUCT_NOT_FOUND', productIds: err.productIds });
    return;
  }
  if (err instanceof TooManyItemsError || err instanceof AmountOverflowError) {
    res.status(400).json({ error: err.code, message: err.message });
    return;
  }
  if (err instanceof InventoryContentionError) {
    log.warn({ err }, 'inventory contention');
    res.status(503).setHeader('Retry-After', '1').json({ error: 'SERVICE_UNAVAILABLE', requestId });
    return;
  }
  if (err instanceof InventoryReadUnavailableError) {
    log.warn({ err }, 'inventory read unavailable');
    res.status(503).setHeader('Retry-After', '1').json({ error: 'SERVICE_UNAVAILABLE', requestId });
    return;
  }
  log.error({ err }, 'request failed');
  res.status(500).json({ error: 'INTERNAL_ERROR', requestId });
};
