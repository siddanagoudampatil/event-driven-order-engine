/**
 * Load test: POST /orders with inventory reservation and outbox write, against LocalStack.
 *
 *   npm run build && npm run loadtest
 *
 * What it does, failing closed at every step:
 *   1. Starts its own LocalStack 4.4.0 container on a loopback port (LOADTEST_LOCALSTACK_PORT,
 *      default 4599). It refuses port 4566, the default endpoint, any non-loopback target, an
 *      existing container with its name, and a port that is already in use.
 *   2. Waits for the init hook to create the tables and queues, then seeds benchmark products
 *      (ids LOADTEST-<run id>-...) in that dedicated instance only.
 *   3. Starts the built API (node dist/server.js) on a loopback port (LOADTEST_API_PORT, default
 *      3999) with LOG_LEVEL=warn, and waits until it answers.
 *   4. Runs autocannon: a 10 s warm-up, then 3 timed runs of 30 s, all at 50 connections. Every
 *      request carries a fresh Idempotency-Key. Each run orders 1 unit of its own newly seeded
 *      product, stocked far beyond what the run can sell, so every response should be 201.
 *      The relay, worker and reconciler are not started.
 *   5. Runs a separate fixed-stock check: 500 attempts for a product with stock 100. It requires
 *      exactly 100 x 201, 400 x 409 INSUFFICIENT_STOCK and final counters 100/100/0.
 *   6. Writes every raw autocannon result and the environment to a JSON file (LOADTEST_OUT,
 *      default measurements/loadtest-<sha>.json), then stops the API and removes the container,
 *      also on failure or Ctrl-C. It stops only what it started.
 *
 * Exit code 0 only if all 3 timed runs were clean (all 201, no errors or timeouts) and the
 * fixed-stock check passed.
 */
import { execFileSync, spawn, type ChildProcess } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { existsSync, mkdirSync, writeFileSync } from 'node:fs';
import { createConnection } from 'node:net';
import { cpus, platform, release, totalmem } from 'node:os';
import { dirname, resolve } from 'node:path';
import { GetCommand } from '@aws-sdk/lib-dynamodb';
import { createDynamoClients } from '#src/aws/clients';
import { parseConfig } from '#src/config';
import { seedInventory } from './seedData';

// autocannon ships no type declarations; this is the subset used here.
interface AutocannonRequest {
  method: string;
  path: string;
  headers: Record<string, string>;
  body: string;
  setupRequest?: (req: AutocannonRequest) => AutocannonRequest;
  onResponse?: (status: number, body: string) => void;
}
interface Histogram {
  average: number;
  p50: number;
  p99: number;
  max: number;
}
export interface AutocannonResult {
  duration: number;
  errors: number;
  timeouts: number;
  resets: number;
  mismatches: number;
  non2xx: number;
  statusCodeStats: Record<string, { count: number }>;
  latency: Histogram;
  requests: Histogram & { total: number };
}
type Autocannon = (opts: Record<string, unknown>) => Promise<AutocannonResult>;
const autocannon = require('autocannon') as Autocannon;

const ROOT = resolve(__dirname, '..');
const LOCALSTACK_IMAGE = 'localstack/localstack:4.4.0';
const DEV_LOCALSTACK_PORT = 4566;
const LOOPBACK = new Set(['127.0.0.1', 'localhost', '::1', '[::1]']);
const CONNECTIONS = 50;
const WARMUP_SECONDS = 10;
const RUN_SECONDS = 30;
const RUNS = 3;
const TIMED_STOCK = 10_000_000;
const FIXED_STOCK = 100;
const FIXED_ATTEMPTS = 500;
const PRICE_CENTS = 1_000;

/** Refuses the default endpoint, port 4566, non-http(s) URLs and anything that is not loopback. */
export function assertSafeEndpoint(raw: string | undefined): URL {
  if (raw === undefined || raw.trim() === '') throw new Error('refusing: no endpoint given (the default is the dev LocalStack on 4566)');
  if (raw.trim().toLowerCase() === 'aws') throw new Error('refusing: "aws" means real AWS');
  let url: URL;
  try {
    url = new URL(raw);
  } catch {
    throw new Error(`refusing: ${raw} is not a URL`);
  }
  if (url.protocol !== 'http:' && url.protocol !== 'https:') throw new Error(`refusing: ${raw} is not http(s)`);
  if (!LOOPBACK.has(url.hostname)) throw new Error(`refusing: ${url.hostname} is not a loopback host`);
  const port = Number(url.port || (url.protocol === 'https:' ? 443 : 80));
  if (port === DEV_LOCALSTACK_PORT) throw new Error(`refusing: port ${DEV_LOCALSTACK_PORT} is the dev LocalStack`);
  return url;
}

/** Reads a port from the environment, refusing privileged ports and the dev LocalStack port. */
export function parsePort(name: string, raw: string | undefined, fallback: number): number {
  const port = raw === undefined || raw === '' ? fallback : Number(raw);
  if (!Number.isInteger(port) || port < 1024 || port > 65_535) throw new Error(`refusing: ${name}=${raw} is not a port in 1024-65535`);
  if (port === DEV_LOCALSTACK_PORT) throw new Error(`refusing: ${name} must not be ${DEV_LOCALSTACK_PORT} (the dev LocalStack)`);
  return port;
}

/** The median of a non-empty list; the mean of the two middle values when the count is even. */
export function median(values: readonly number[]): number {
  if (values.length === 0) throw new Error('median of no values');
  const s = [...values].sort((a, b) => a - b);
  const mid = Math.floor(s.length / 2);
  return s.length % 2 === 1 ? (s[mid] as number) : ((s[mid - 1] as number) + (s[mid] as number)) / 2;
}

/** The per-run figures the report publishes. */
export interface RunSummary {
  totalResponses: number;
  created201: number;
  otherStatuses: Record<string, number>;
  timeouts: number;
  connectionErrors: number;
  resets: number;
  durationSeconds: number;
  successfulPerSecond: number;
  p50Ms: number;
  p99Ms: number;
  clean: boolean;
}

/** Reduces one autocannon result to the reported fields. A run is clean only if every response was 201. */
export function summarizeRun(r: AutocannonResult): RunSummary {
  const statuses = Object.fromEntries(Object.entries(r.statusCodeStats).map(([code, v]) => [code, v.count]));
  const created201 = statuses['201'] ?? 0;
  const otherStatuses = Object.fromEntries(Object.entries(statuses).filter(([code]) => code !== '201'));
  const totalResponses = Object.values(statuses).reduce((a, b) => a + b, 0);
  // autocannon counts a timeout as an error too; connection errors are the rest.
  const connectionErrors = r.errors - r.timeouts;
  return {
    totalResponses,
    created201,
    otherStatuses,
    timeouts: r.timeouts,
    connectionErrors,
    resets: r.resets,
    durationSeconds: r.duration,
    successfulPerSecond: created201 / r.duration,
    p50Ms: r.latency.p50,
    p99Ms: r.latency.p99,
    clean:
      totalResponses > 0 &&
      created201 === totalResponses &&
      r.errors === 0 &&
      r.timeouts === 0 &&
      r.mismatches === 0 &&
      r.resets === 0,
  };
}

/** Runs a command and returns its trimmed stdout, throwing if it fails. */
const sh = (cmd: string, args: string[]) => execFileSync(cmd, args, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }).trim();
/** Like sh, but returns `fallback` if the command fails. */
const shOr = (cmd: string, args: string[], fallback: string) => {
  try {
    return sh(cmd, args);
  } catch {
    return fallback;
  }
};
/** Resolves after `ms` milliseconds. */
const delay = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Whether something already accepts TCP connections on 127.0.0.1:`port`. */
function portInUse(port: number): Promise<boolean> {
  return new Promise((done) => {
    const socket = createConnection({ host: '127.0.0.1', port });
    socket.once('connect', () => (socket.destroy(), done(true)));
    socket.once('error', () => done(false));
  });
}

/**
 * Starts the isolated stack, runs the benchmark and the fixed-stock check, writes the report and
 * always cleans up.
 */
async function main(): Promise<void> {
  const runId = `${Date.now().toString(36)}${randomUUID().slice(0, 4)}`.toUpperCase();
  const lsPort = parsePort('LOADTEST_LOCALSTACK_PORT', process.env['LOADTEST_LOCALSTACK_PORT'], 4599);
  const apiPort = parsePort('LOADTEST_API_PORT', process.env['LOADTEST_API_PORT'], 3999);
  const endpoint = assertSafeEndpoint(`http://127.0.0.1:${lsPort}`).toString().replace(/\/$/, '');
  const apiUrl = assertSafeEndpoint(`http://127.0.0.1:${apiPort}`).toString().replace(/\/$/, '');
  const container = `oe_loadtest_${runId.toLowerCase()}`;
  const sha = sh('git', ['-C', ROOT, 'rev-parse', 'HEAD']);
  const dirty = sh('git', ['-C', ROOT, 'status', '--porcelain']) !== '';
  const out = resolve(ROOT, process.env['LOADTEST_OUT'] || `measurements/loadtest-${sha.slice(0, 7)}.json`);

  if (!existsSync(resolve(ROOT, 'dist/server.js'))) throw new Error('dist/server.js is missing: run npm run build first');
  if (shOr('docker', ['ps', '-a', '--filter', `name=^${container}$`, '--format', '{{.Names}}'], '') !== '') {
    throw new Error(`refusing: container ${container} already exists`);
  }
  if (await portInUse(lsPort)) throw new Error(`refusing: port ${lsPort} is already in use`);
  if (await portInUse(apiPort)) throw new Error(`refusing: port ${apiPort} is already in use`);

  let containerStarted = false;
  let api: ChildProcess | undefined;
  let clients: ReturnType<typeof createDynamoClients> | undefined;
  /** Stops only what this run started: the API process, then the container. Safe to call twice. */
  const cleanup = async () => {
    clients?.destroy();
    clients = undefined;
    if (api !== undefined && api.exitCode === null) {
      const exited = new Promise((r) => api?.once('exit', r));
      api.kill('SIGTERM');
      await Promise.race([exited, delay(10_000)]);
      if (api.exitCode === null) api.kill('SIGKILL');
    }
    api = undefined;
    if (containerStarted) {
      shOr('docker', ['rm', '-f', container], '');
      containerStarted = false;
      console.log(`removed ${container}`);
    }
  };
  /** On Ctrl-C or SIGTERM, cleans up before exiting. */
  const onSignal = (signal: NodeJS.Signals) => {
    console.error(`\n${signal}: stopping the API and removing ${container}`);
    void cleanup().then(() => process.exit(130));
  };
  process.once('SIGINT', onSignal);
  process.once('SIGTERM', onSignal);

  try {
    console.log(`starting ${LOCALSTACK_IMAGE} as ${container} on ${endpoint}`);
    sh('docker', [
      'run', '-d', '--name', container,
      '-p', `127.0.0.1:${lsPort}:4566`,
      '-e', 'SERVICES=sqs,dynamodb', '-e', 'AWS_DEFAULT_REGION=us-east-1',
      '-v', `${resolve(ROOT, 'scripts/localstack-init.sh')}:/etc/localstack/init/ready.d/localstack-init.sh:ro`,
      LOCALSTACK_IMAGE,
    ]);
    containerStarted = true;
    console.log(sh(resolve(ROOT, 'scripts/ci/wait-for-localstack.sh'), [container, endpoint]).split('\n').pop());

    // Only the endpoint is taken from here: no other environment reaches the benchmark's config.
    const config = parseConfig({ AWS_ENDPOINT: endpoint });
    clients = createDynamoClients(config);
    /** Benchmark product ids are namespaced by run id, so runs never share stock. */
    const product = (name: string) => `LOADTEST-${runId}-${name}`;
    /** Seeds one benchmark product with the given stock. */
    const seed = (productId: string, stock: number) =>
      seedInventory(clients!.doc, config.inventoryTable, [{ productId, stock, priceCents: PRICE_CENTS }]);
    /** Strongly consistent read of one inventory item. */
    const readInventory = async (productId: string) =>
      (await clients!.doc.send(new GetCommand({ TableName: config.inventoryTable, Key: { productId }, ConsistentRead: true }))).Item;

    api = spawn(process.execPath, [resolve(ROOT, 'dist/server.js')], {
      cwd: ROOT,
      env: { PATH: process.env['PATH'] ?? '', AWS_ENDPOINT: endpoint, PORT: String(apiPort), LOG_LEVEL: 'warn' },
      stdio: ['ignore', 'inherit', 'inherit'],
    });
    const apiExited = new Promise<never>((_, reject) =>
      api?.once('exit', (code) => reject(new Error(`the API exited early (code ${code})`))),
    );
    apiExited.catch(() => undefined);
    const deadline = Date.now() + 30_000;
    for (;;) {
      if (api.exitCode !== null) await apiExited;
      try {
        const res = await fetch(`${apiUrl}/orders/${randomUUID()}`);
        if (res.status === 404) break;
      } catch {
        // not listening yet
      }
      if (Date.now() > deadline) throw new Error('the API did not answer within 30 s');
      await delay(250);
    }
    console.log(`API ready at ${apiUrl} (node dist/server.js, LOG_LEVEL=warn)`);

    /** The autocannon request template: one POST /orders for 1 unit of `productId`. */
    const orderRequests = (productId: string, onResponse?: (status: number, body: string) => void): AutocannonRequest[] => [
      {
        method: 'POST',
        path: '/orders',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ customerId: 'loadtest', items: [{ productId, quantity: 1 }] }),
        // Called for every request: each one gets its own Idempotency-Key.
        setupRequest: (req) => ({ ...req, headers: { ...req.headers, 'idempotency-key': `lt-${randomUUID()}` } }),
        ...(onResponse === undefined ? {} : { onResponse }),
      },
    ];
    /** One autocannon run against the API with the shared connection settings. */
    const bench = (title: string, productId: string, extra: Record<string, unknown>, onResponse?: (s: number, b: string) => void) =>
      autocannon({ title, url: apiUrl, connections: CONNECTIONS, pipelining: 1, timeout: 10, requests: orderRequests(productId, onResponse), ...extra });

    await seed(product('WARMUP'), TIMED_STOCK);
    console.log(`warm-up: ${WARMUP_SECONDS} s at ${CONNECTIONS} connections`);
    const warmup = await bench('warm-up', product('WARMUP'), { duration: WARMUP_SECONDS });

    const runs: Array<{ productId: string; reservedAfterRun: unknown; raw: AutocannonResult; summary: RunSummary }> = [];
    for (let i = 1; i <= RUNS; i++) {
      const productId = product(`RUN${i}`);
      await seed(productId, TIMED_STOCK);
      console.log(`run ${i}/${RUNS}: ${RUN_SECONDS} s at ${CONNECTIONS} connections`);
      const raw = await bench(`run ${i}`, productId, { duration: RUN_SECONDS });
      const summary = summarizeRun(raw);
      // Requests still in flight when autocannon stops may commit without being counted, so this
      // can exceed the counted 201s; it is recorded, not asserted.
      const reservedAfterRun = (await readInventory(productId))?.['reserved'];
      runs.push({ productId, reservedAfterRun, raw, summary });
      console.log(`  ${JSON.stringify({ ...summary, reservedAfterRun })}`);
    }

    // Fixed-stock check: more attempts than stock, every response accounted for.
    const fixedId = product('FIXED');
    await seed(fixedId, FIXED_STOCK);
    const tally = { created: 0, insufficient: 0, unexpected: [] as string[] };
    console.log(`fixed-stock check: ${FIXED_ATTEMPTS} attempts for stock ${FIXED_STOCK}`);
    const fixedRaw = await bench('fixed-stock', fixedId, { amount: FIXED_ATTEMPTS }, (status, body) => {
      if (status === 201) tally.created++;
      else if (status === 409) {
        try {
          const b = JSON.parse(body) as { error?: string; productId?: string };
          if (b.error === 'INSUFFICIENT_STOCK' && b.productId === fixedId) tally.insufficient++;
          else tally.unexpected.push(`409 ${body}`);
        } catch {
          tally.unexpected.push(`409 ${body}`);
        }
      } else tally.unexpected.push(`${status} ${body.slice(0, 200)}`);
    });
    const fixedInventory = await readInventory(fixedId);
    const fixedChecks = {
      created201: tally.created,
      insufficientStock409: tally.insufficient,
      unexpected: tally.unexpected.slice(0, 20),
      unexpectedCount: tally.unexpected.length,
      errors: fixedRaw.errors,
      timeouts: fixedRaw.timeouts,
      finalInventory: { stock: fixedInventory?.['stock'], reserved: fixedInventory?.['reserved'], available: fixedInventory?.['available'] },
    };
    const fixedPassed =
      tally.created === FIXED_STOCK &&
      tally.insufficient === FIXED_ATTEMPTS - FIXED_STOCK &&
      tally.unexpected.length === 0 &&
      fixedRaw.errors === 0 &&
      fixedRaw.timeouts === 0 &&
      fixedInventory?.['stock'] === FIXED_STOCK &&
      fixedInventory?.['reserved'] === FIXED_STOCK &&
      fixedInventory?.['available'] === 0;
    console.log(`  ${fixedPassed ? 'PASS' : 'FAIL'} ${JSON.stringify(fixedChecks)}`);

    const clean = runs.filter((r) => r.summary.clean).map((r) => r.summary);
    const summary =
      clean.length === RUNS
        ? {
            basis: `median of ${RUNS} clean runs; p50/p99 are medians of run-level percentiles`,
            totalResponses: median(clean.map((s) => s.totalResponses)),
            successfulPerSecond: median(clean.map((s) => s.successfulPerSecond)),
            p50Ms: median(clean.map((s) => s.p50Ms)),
            p99Ms: median(clean.map((s) => s.p99Ms)),
          }
        : { basis: `not published: only ${clean.length} of ${RUNS} runs were clean` };

    const containerInfo = JSON.parse(sh('docker', ['inspect', container]))[0] as {
      HostConfig: { NanoCpus: number; Memory: number; CpusetCpus: string };
    };
    const environment = {
      gitSha: sha,
      workingTreeDirty: dirty,
      node: process.version,
      os: `${platform()} ${release()}${platform() === 'darwin' ? ` (macOS ${shOr('sw_vers', ['-productVersion'], '?')})` : ''}`,
      cpu: `${cpus()[0]?.model ?? '?'} x ${cpus().length}`,
      memoryGiB: Math.round(totalmem() / 2 ** 30),
      localstackImage: LOCALSTACK_IMAGE,
      localstackVersion: ((await (await fetch(`${endpoint}/_localstack/health`)).json()) as { version?: string }).version,
      docker: {
        server: shOr('docker', ['version', '--format', '{{.Server.Version}}'], '?'),
        engineCpus: Number(shOr('docker', ['info', '--format', '{{.NCPU}}'], 'NaN')),
        engineMemoryGiB: Math.round(Number(shOr('docker', ['info', '--format', '{{.MemTotal}}'], 'NaN')) / 2 ** 30),
        containerCpuLimit: containerInfo.HostConfig.NanoCpus === 0 ? 'none' : containerInfo.HostConfig.NanoCpus / 1e9,
        containerMemoryLimit: containerInfo.HostConfig.Memory === 0 ? 'none' : containerInfo.HostConfig.Memory,
        containerCpuset: containerInfo.HostConfig.CpusetCpus || 'none',
      },
    };
    const report = {
      label: 'POST /orders with inventory reservation and outbox write',
      setup: {
        api: 'node dist/server.js, LOG_LEVEL=warn; relay, worker and reconciler not running',
        payload: { customerId: 'loadtest', items: [{ productId: '<per-run product>', quantity: 1 }] },
        idempotencyKey: 'a fresh key on every request, warm-up included',
        stock: `each timed run orders its own newly seeded product with stock ${TIMED_STOCK}; same tables for all runs (orders from earlier runs stay)`,
        connections: CONNECTIONS,
        warmupSeconds: WARMUP_SECONDS,
        runSeconds: RUN_SECONDS,
        runs: RUNS,
      },
      environment,
      runs: runs.map((r) => ({ productId: r.productId, reservedAfterRun: r.reservedAfterRun, summary: r.summary })),
      summary,
      fixedStock: { productId: fixedId, stock: FIXED_STOCK, attempts: FIXED_ATTEMPTS, passed: fixedPassed, ...fixedChecks },
      raw: { warmup, runs: runs.map((r) => r.raw), fixedStock: fixedRaw },
    };
    mkdirSync(dirname(out), { recursive: true });
    writeFileSync(out, `${JSON.stringify(report, null, 2)}\n`);
    console.log(`\nraw results: ${out}`);
    console.log(JSON.stringify({ environment, runs: report.runs.map((r) => r.summary), summary, fixedPassed }, null, 2));
    if (clean.length !== RUNS || !fixedPassed) process.exitCode = 1;
  } finally {
    await cleanup();
    process.removeListener('SIGINT', onSignal);
    process.removeListener('SIGTERM', onSignal);
  }
}

if (require.main === module) {
  main().catch((err: unknown) => {
    console.error(`loadtest failed: ${err instanceof Error ? err.message : String(err)}`);
    process.exitCode = 1;
  });
}
