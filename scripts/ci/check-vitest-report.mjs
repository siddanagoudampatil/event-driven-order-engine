#!/usr/bin/env node
// Checks a Vitest JSON report (--reporter=json --outputFile.json=<file>) for CI:
//   - every test file under test/ appears in the report (nothing excluded or silently undiscovered),
//   - every test passed: no skipped, todo, pending or failed tests,
//   - the integration project ran: each test/integration file reported at least one passed test.
// A healthy LocalStack does not prove this; only the test results can.
// Prints a per-project summary, and appends it to $GITHUB_STEP_SUMMARY when that is set.
// Usage: node scripts/ci/check-vitest-report.mjs <report.json>
import { appendFileSync, readFileSync, readdirSync } from 'node:fs';
import { join, relative, resolve } from 'node:path';

const reportPath = process.argv[2];
if (!reportPath) {
  console.error('usage: check-vitest-report.mjs <report.json>');
  process.exit(2);
}
const root = process.cwd();
const report = JSON.parse(readFileSync(reportPath, 'utf8'));
const problems = [];

// The test files under `dir`, as sorted repository-relative paths.
const onDisk = (dir) =>
  readdirSync(join(root, dir), { recursive: true })
    .map(String)
    .filter((f) => f.endsWith('.test.ts'))
    .map((f) => join(dir, f).split('\\').join('/'))
    .sort();
const projects = { unit: onDisk('test/unit'), integration: onDisk('test/integration') };

const byFile = new Map(
  (report.testResults ?? []).map((r) => [relative(root, resolve(r.name)).split('\\').join('/'), r]),
);

const rows = [];
for (const [project, files] of Object.entries(projects)) {
  if (files.length === 0) problems.push(`no ${project} test files found under test/${project}`);
  const row = { project, files: files.length, tests: 0, passed: 0, skipped: 0, failed: 0 };
  for (const file of files) {
    const result = byFile.get(file);
    if (!result) {
      problems.push(`${file}: not in the report (excluded or not discovered)`);
      continue;
    }
    const tests = result.assertionResults ?? [];
    if (tests.length === 0) problems.push(`${file}: reported no tests (${result.message || result.status})`);
    if (result.status !== 'passed') problems.push(`${file}: file status ${result.status} ${result.message ?? ''}`.trim());
    for (const t of tests) {
      row.tests++;
      if (t.status === 'passed') row.passed++;
      else if (t.status === 'failed') row.failed++;
      else row.skipped++; // skipped, pending, todo, disabled
      if (t.status !== 'passed') problems.push(`${file} > ${t.fullName ?? t.title}: ${t.status}`);
    }
    if (project === 'integration' && !tests.some((t) => t.status === 'passed')) {
      problems.push(`${file}: no integration test actually ran`);
    }
  }
  rows.push(row);
}
for (const file of byFile.keys()) {
  if (!Object.values(projects).some((files) => files.includes(file))) {
    problems.push(`${file}: reported, but not under test/unit or test/integration`);
  }
}

const total = rows.reduce(
  (a, r) => ({ tests: a.tests + r.tests, passed: a.passed + r.passed, skipped: a.skipped + r.skipped, failed: a.failed + r.failed }),
  { tests: 0, passed: 0, skipped: 0, failed: 0 },
);
if (report.numTotalTests !== total.tests) {
  problems.push(`report totals (${report.numTotalTests}) differ from per-file totals (${total.tests})`);
}

const lines = [
  '| Project | Files | Tests | Passed | Skipped | Failed |',
  '|---|---:|---:|---:|---:|---:|',
  ...rows.map((r) => `| ${r.project} | ${r.files} | ${r.tests} | ${r.passed} | ${r.skipped} | ${r.failed} |`),
  `| **total** | ${rows.reduce((a, r) => a + r.files, 0)} | ${total.tests} | ${total.passed} | ${total.skipped} | ${total.failed} |`,
];
const verdict =
  problems.length === 0
    ? `OK: all ${total.tests} tests passed, 0 skipped; every unit and integration file ran.`
    : `FAILED: ${problems.length} problem(s):\n${problems.map((p) => `- ${p}`).join('\n')}`;

console.log(`Vitest report check (${process.version})\n${lines.join('\n')}\n${verdict}`);
if (process.env.GITHUB_STEP_SUMMARY) {
  appendFileSync(
    process.env.GITHUB_STEP_SUMMARY,
    `### Tests on Node ${process.version}\n\n${lines.join('\n')}\n\n${verdict}\n`,
  );
}
process.exit(problems.length === 0 ? 0 : 1);
