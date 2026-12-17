/** Unit tests for the load test's safety guards and its run summaries. */

import { describe, expect, it } from 'vitest';
import { assertSafeEndpoint, median, parsePort, summarizeRun, type AutocannonResult } from '#scripts/loadtest';

describe('loadtest guards (fail closed)', () => {
  it('refuses the default endpoint, port 4566, real AWS and non-loopback hosts', () => {
    expect(() => assertSafeEndpoint(undefined)).toThrow(/no endpoint/);
    expect(() => assertSafeEndpoint('')).toThrow(/no endpoint/);
    expect(() => assertSafeEndpoint('aws')).toThrow(/real AWS/);
    expect(() => assertSafeEndpoint('http://localhost:4566')).toThrow(/4566/);
    expect(() => assertSafeEndpoint('http://127.0.0.1:4566')).toThrow(/4566/);
    expect(() => assertSafeEndpoint('http://localstack:4599')).toThrow(/loopback/);
    expect(() => assertSafeEndpoint('http://10.0.0.5:4599')).toThrow(/loopback/);
    expect(() => assertSafeEndpoint('https://dynamodb.us-east-1.amazonaws.com')).toThrow(/loopback/);
    expect(() => assertSafeEndpoint('ftp://127.0.0.1:4599')).toThrow(/http/);
    expect(() => assertSafeEndpoint('not a url')).toThrow(/not a URL/);
    expect(assertSafeEndpoint('http://127.0.0.1:4599').port).toBe('4599');
    expect(assertSafeEndpoint('http://[::1]:4599').hostname).toBe('[::1]');
  });

  it('accepts only non-privileged ports other than 4566', () => {
    expect(parsePort('P', undefined, 4599)).toBe(4599);
    expect(parsePort('P', '4610', 4599)).toBe(4610);
    expect(() => parsePort('P', '4566', 4599)).toThrow(/4566/);
    expect(() => parsePort('P', '80', 4599)).toThrow(/1024-65535/);
    expect(() => parsePort('P', 'abc', 4599)).toThrow(/1024-65535/);
  });
});

describe('loadtest summaries', () => {
  /** A clean 30 s autocannon result with 3000 responses, all 201; `over` replaces fields. */
  const result = (over: Partial<AutocannonResult> = {}): AutocannonResult => ({
    duration: 30,
    errors: 0,
    timeouts: 0,
    resets: 0,
    mismatches: 0,
    non2xx: 0,
    statusCodeStats: { '201': { count: 3000 } },
    latency: { average: 10, p50: 9, p99: 40, max: 80 },
    requests: { average: 100, p50: 100, p99: 120, max: 130, total: 3000 },
    ...over,
  });

  it('reports successful requests per second from 201s only, and p50/p99 latency', () => {
    expect(summarizeRun(result())).toEqual({
      totalResponses: 3000,
      created201: 3000,
      otherStatuses: {},
      timeouts: 0,
      connectionErrors: 0,
      resets: 0,
      durationSeconds: 30,
      successfulPerSecond: 100,
      p50Ms: 9,
      p99Ms: 40,
      clean: true,
    });
  });

  it('a run with any non-201 response, timeout or connection error is not clean', () => {
    expect(summarizeRun(result({ statusCodeStats: { '201': { count: 10 }, '409': { count: 1 } } }))).toMatchObject({
      clean: false,
      otherStatuses: { '409': 1 },
      totalResponses: 11,
    });
    expect(summarizeRun(result({ errors: 2, timeouts: 1 }))).toMatchObject({ clean: false, timeouts: 1, connectionErrors: 1 });
    expect(summarizeRun(result({ statusCodeStats: {} })).clean).toBe(false);
  });

  // The median takes the middle value of an odd count, averages the two middle values of an even
  // count, and rejects an empty list.
  it('median of odd and even counts', () => {
    expect(median([3, 1, 2])).toBe(2);
    expect(median([4, 1, 3, 2])).toBe(2.5);
    expect(() => median([])).toThrow();
  });
});
