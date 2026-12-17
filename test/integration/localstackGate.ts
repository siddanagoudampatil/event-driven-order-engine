/**
 * Decides whether the integration suite runs, given whether LocalStack answered.
 *
 * By default an unreachable LocalStack skips the suite with a warning, so `npm test` still works on
 * a machine without Docker. With REQUIRE_LOCALSTACK=1 (set in CI) an unreachable LocalStack is an
 * error instead: a skipped suite must never look like a passing one.
 */

/** Run the integration suite, or skip it with a warning to print. */
export type IntegrationGate = { run: true } | { run: false; warning: string };

/** Parses REQUIRE_LOCALSTACK. Unknown values are rejected so a typo cannot silently disable it. */
export function parseRequireLocalstack(value: string | undefined): boolean {
  const normalized = (value ?? '').trim().toLowerCase();
  if (normalized === '' || normalized === '0' || normalized === 'false') return false;
  if (normalized === '1' || normalized === 'true') return true;
  throw new Error(`REQUIRE_LOCALSTACK must be 1/true or 0/false (or unset); got ${JSON.stringify(value)}.`);
}

/** Runs when LocalStack answered; otherwise skips with a warning, or throws if REQUIRE_LOCALSTACK is set. */
export function decideIntegrationRun(options: {
  endpoint: string;
  reachable: boolean;
  requireLocalstack: boolean;
}): IntegrationGate {
  const { endpoint, reachable, requireLocalstack } = options;
  if (reachable) return { run: true };
  if (requireLocalstack) {
    throw new Error(
      `REQUIRE_LOCALSTACK is set, but LocalStack is unreachable at ${endpoint}. ` +
        'The integration tests would be skipped, so the run fails instead.',
    );
  }
  return {
    run: false,
    warning: [
      '',
      '================================================================================',
      ` SKIPPING integration tests: LocalStack is unreachable at ${endpoint}.`,
      ' Start it with `docker compose up -d` and re-run `npm test`.',
      ' The no-oversell concurrency test has NOT run.',
      ' Set REQUIRE_LOCALSTACK=1 to make this a failure instead of a skip.',
      '================================================================================',
      '',
    ].join('\n'),
  };
}
