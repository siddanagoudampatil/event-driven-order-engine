import type { TestProject } from 'vitest/node';
import { loadConfig } from '../../src/config';

declare module 'vitest' {
  export interface ProvidedContext {
    localstackReachable: boolean;
  }
}

/**
 * Decides ONCE whether the integration suite runs. It is skipped only when nothing answers at the
 * LocalStack endpoint. If LocalStack answers, the suite runs, and any setup or test failure fails
 * the run. A skipped suite is not a pass for the no-oversell checks.
 */
export default async function setup(project: TestProject): Promise<void> {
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
  if (!reachable) {
    console.warn(
      [
        '',
        '================================================================================',
        ` SKIPPING integration tests: LocalStack is unreachable at ${config.endpoint}.`,
        ' Start it with `docker compose up -d` and re-run `npm test`.',
        ' The no-oversell concurrency test has NOT run.',
        '================================================================================',
        '',
      ].join('\n'),
    );
  }
  project.provide('localstackReachable', reachable);
}
