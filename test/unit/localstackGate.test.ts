/**
 * Unit tests for the integration gate: REQUIRE_LOCALSTACK turns an unreachable LocalStack into a
 * failure, never a silent skip.
 */

import { describe, expect, it } from 'vitest';
import { decideIntegrationRun, parseRequireLocalstack } from '#test/integration/localstackGate';

describe('integration gate (REQUIRE_LOCALSTACK)', () => {
  it('REQUIRE_LOCALSTACK=1 turns an unreachable LocalStack into a failure instead of a skip', () => {
    const endpoint = 'http://localhost:4599';

    // Strict mode: unreachable fails with a clear message; reachable runs.
    const required = parseRequireLocalstack('1');
    expect(required).toBe(true);
    expect(() => decideIntegrationRun({ endpoint, reachable: false, requireLocalstack: required })).toThrow(
      /REQUIRE_LOCALSTACK is set, but LocalStack is unreachable at http:\/\/localhost:4599/,
    );
    expect(decideIntegrationRun({ endpoint, reachable: true, requireLocalstack: required })).toEqual({ run: true });

    // Default (unset): the existing behaviour is kept, a warned skip.
    const optional = parseRequireLocalstack(undefined);
    expect(optional).toBe(false);
    const gate = decideIntegrationRun({ endpoint, reachable: false, requireLocalstack: optional });
    expect(gate.run).toBe(false);
    expect(gate.run === false && gate.warning).toMatch(/SKIPPING integration tests: LocalStack is unreachable/);

    // A typo must not silently disable strict mode.
    expect(() => parseRequireLocalstack('yes')).toThrow(/REQUIRE_LOCALSTACK must be/);
  });
});
