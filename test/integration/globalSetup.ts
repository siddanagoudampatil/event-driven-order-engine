/** Vitest global setup for the integration project: checks once whether LocalStack is reachable. */

import type { TestProject } from 'vitest/node' with { 'resolution-mode': 'import' };
// Relative on purpose: Vitest loads globalSetup outside the test environment, where the "source"
// condition for #src/* does not apply. src/config.ts imports only node: builtins and zod. This is
// the single exception allowed by scripts/importGuard.ts.
import { loadConfig } from '../../src/config';
import { decideIntegrationRun, parseRequireLocalstack } from './localstackGate';

declare module 'vitest' {
  export interface ProvidedContext {
    localstackReachable: boolean;
  }
}

/**
 * Decides ONCE whether the integration suite runs. It is skipped only when nothing answers at the
 * LocalStack endpoint, and with REQUIRE_LOCALSTACK=1 even that is a failure (see localstackGate).
 * If LocalStack answers, the suite runs, and any setup or test failure fails the run. A skipped
 * suite is not a pass for the no-oversell checks.
 */
export default async function setup(project: TestProject): Promise<void> {
  const requireLocalstack = parseRequireLocalstack(process.env.REQUIRE_LOCALSTACK);
  const config = loadConfig();
  if (!config.isLocalStack || config.endpoint === undefined) {
    throw new Error(
      `Integration tests only run against a local LocalStack endpoint; AWS_ENDPOINT resolves to ${config.endpoint ?? 'real AWS'}.`,
    );
  }
  let reachable = false;
  try {
    const res = await fetch(`${config.endpoint}/_localstack/health`, { signal: AbortSignal.timeout(2_000) });
    reachable = true; // Any HTTP answer means LocalStack is up; health details are checked by the tests.
    await res.body?.cancel();
  } catch {
    reachable = false;
  }
  const gate = decideIntegrationRun({ endpoint: config.endpoint, reachable, requireLocalstack });
  if (!gate.run) console.warn(gate.warning);
  project.provide('localstackReachable', gate.run);
}
