import { existsSync } from 'node:fs';
import { resolve } from 'node:path';
import { z } from 'zod';

/**
 * Configuration is read from process.env. If a `.env` file exists in the current working
 * directory (the repo root when using the npm scripts), it is loaded first with Node's
 * native `process.loadEnvFile` (Node >= 20.12). Variables already set in the environment
 * take precedence over values in `.env`.
 *
 * Endpoint selection:
 *   - AWS_ENDPOINT unset            -> LocalStack at http://localhost:4566 (default)
 *   - AWS_ENDPOINT=<url>            -> that endpoint
 *   - AWS_ENDPOINT=aws              -> real AWS: no endpoint override, default credential chain
 *
 * Dummy `test` credentials are used only when the endpoint host is recognized as local
 * LocalStack (localhost, 127.0.0.1, ::1, localstack). Any other endpoint uses the SDK's
 * default credential provider chain.
 */

export const REAL_AWS_SENTINEL = 'aws';
const LOCAL_HOSTS = new Set(['localhost', '127.0.0.1', '::1', '[::1]', 'localstack']);

let envFileLoaded = false;
export function loadEnvFile(path = resolve(process.cwd(), '.env')): void {
  if (envFileLoaded) return;
  envFileLoaded = true;
  if (existsSync(path)) process.loadEnvFile(path);
}

const EnvSchema = z.object({
  AWS_ENDPOINT: z.string().trim().default('http://localhost:4566'),
  AWS_REGION: z.string().trim().min(1).default('us-east-1'),
  INVENTORY_TABLE: z.string().trim().min(1).default('Inventory'),
  ORDERS_TABLE: z.string().trim().min(1).default('Orders'),
  ORDER_EVENTS_QUEUE: z.string().trim().min(1).default('order-events-queue'),
  PORT: z.coerce.number().int().min(0).max(65535).default(3000),
  DYNAMODB_REQUEST_TIMEOUT_MS: z.coerce.number().int().min(100).max(120_000).default(10_000),
  LOG_LEVEL: z.enum(['fatal', 'error', 'warn', 'info', 'debug', 'trace', 'silent']).default('info'),
});

export interface AppConfig {
  /** Undefined means "use real AWS endpoints". */
  readonly endpoint: string | undefined;
  /** True only when the endpoint is a recognized local LocalStack host. */
  readonly isLocalStack: boolean;
  readonly region: string;
  readonly inventoryTable: string;
  readonly ordersTable: string;
  readonly orderEventsQueue: string;
  readonly port: number;
  /** Per-attempt socket timeout for DynamoDB calls. A timed-out write is treated as ambiguous. */
  readonly dynamoRequestTimeoutMs: number;
  readonly logLevel: z.infer<typeof EnvSchema>['LOG_LEVEL'];
}

export function isLocalStackEndpoint(endpoint: string | undefined): boolean {
  if (endpoint === undefined) return false;
  try {
    return LOCAL_HOSTS.has(new URL(endpoint).hostname);
  } catch {
    return false;
  }
}

export function parseConfig(env: NodeJS.ProcessEnv): AppConfig {
  const parsed = EnvSchema.parse({
    ...env,
    // Treat empty strings as unset so `KEY=` in .env falls back to the default.
    AWS_ENDPOINT: env['AWS_ENDPOINT'] || undefined,
    AWS_REGION: env['AWS_REGION'] || undefined,
    PORT: env['PORT'] || undefined,
    DYNAMODB_REQUEST_TIMEOUT_MS: env['DYNAMODB_REQUEST_TIMEOUT_MS'] || undefined,
  });

  let endpoint: string | undefined;
  if (parsed.AWS_ENDPOINT.toLowerCase() === REAL_AWS_SENTINEL) {
    endpoint = undefined;
  } else {
    try {
      endpoint = new URL(parsed.AWS_ENDPOINT).toString().replace(/\/$/, '');
    } catch {
      throw new Error(
        `AWS_ENDPOINT must be a URL or "${REAL_AWS_SENTINEL}" (got "${parsed.AWS_ENDPOINT}")`,
      );
    }
  }

  return {
    endpoint,
    isLocalStack: isLocalStackEndpoint(endpoint),
    region: parsed.AWS_REGION,
    inventoryTable: parsed.INVENTORY_TABLE,
    ordersTable: parsed.ORDERS_TABLE,
    orderEventsQueue: parsed.ORDER_EVENTS_QUEUE,
    port: parsed.PORT,
    dynamoRequestTimeoutMs: parsed.DYNAMODB_REQUEST_TIMEOUT_MS,
    logLevel: parsed.LOG_LEVEL,
  };
}

export function loadConfig(): AppConfig {
  loadEnvFile();
  return parseConfig(process.env);
}
