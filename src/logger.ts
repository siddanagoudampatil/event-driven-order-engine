/** Structured logging: one pino factory shared by the API and the background processes. */

import pino, { type DestinationStream, type Logger, type LevelWithSilent } from 'pino';

export type { Logger };

/**
 * JSON logs to stdout (or `destination`, used by tests to capture log lines).
 * For readable local output: `npm run dev | npx pino-pretty`.
 */
export function createLogger(level: LevelWithSilent = 'info', destination?: DestinationStream): Logger {
  const options = {
    level,
    base: { service: 'order-engine' },
    timestamp: pino.stdTimeFunctions.isoTime,
    // Serialize errors with name/message/stack for logs only. AWS error objects carry request
    // metadata; responses never include them (see src/app.ts).
    serializers: { err: pino.stdSerializers.err },
  };
  return destination === undefined ? pino(options) : pino(options, destination);
}
