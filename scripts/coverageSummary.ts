/**
 * Prints coverage totals for two scopes from coverage/coverage-summary.json (written by
 * `vitest run --coverage`, see vitest.config.mts):
 *
 *   overall: src/ + scripts/ (every eligible file, including files no test loads)
 *   src/:    src/ only
 *
 * test/, generated output and dependencies are never measured. Run through `npm run coverage`.
 */
import { readFileSync } from 'node:fs';
import { relative, resolve } from 'node:path';

/** One coverage metric for one file, as the json-summary reporter writes it. */
interface Metric {
  total: number;
  covered: number;
  pct: number | 'Unknown';
}
type Metrics = Record<'lines' | 'statements' | 'functions' | 'branches', Metric>;

const METRICS = ['lines', 'branches', 'functions', 'statements'] as const;

/** Totals each metric over the files `inScope` selects, and lists those with no covered line. */
export function sumScope(files: Record<string, Metrics>, inScope: (path: string) => boolean) {
  const paths = Object.keys(files).filter(inScope);
  const totals = Object.fromEntries(
    METRICS.map((m) => {
      const total = paths.reduce((s, p) => s + (files[p]?.[m].total ?? 0), 0);
      const covered = paths.reduce((s, p) => s + (files[p]?.[m].covered ?? 0), 0);
      return [m, { total, covered, pct: total === 0 ? 100 : (100 * covered) / total }];
    }),
  ) as Record<(typeof METRICS)[number], { total: number; covered: number; pct: number }>;
  const untouched = paths.filter((p) => files[p]?.lines.covered === 0 && (files[p]?.lines.total ?? 0) > 0);
  return { files: paths.length, untouched, totals };
}

/** Reads the coverage summary and prints the overall and src/-only table. */
function main(): void {
  const root = resolve(__dirname, '..');
  const raw = JSON.parse(readFileSync(resolve(root, 'coverage/coverage-summary.json'), 'utf8')) as Record<string, Metrics>;
  const files = Object.fromEntries(
    Object.entries(raw)
      .filter(([k]) => k !== 'total')
      .map(([k, v]) => [relative(root, k), v]),
  );
  const outside = Object.keys(files).filter((p) => !p.startsWith('src/') && !p.startsWith('scripts/'));
  if (outside.length > 0) throw new Error(`unexpected files in the coverage report: ${outside.join(', ')}`);

  const scopes = [
    { name: 'overall (src/ + scripts/)', s: sumScope(files, () => true) },
    { name: 'src/ only', s: sumScope(files, (p) => p.startsWith('src/')) },
  ];
  console.log('\n| Scope | Files | Lines | Branches | Functions | Statements |');
  console.log('|---|---:|---|---|---|---|');
  for (const { name, s } of scopes) {
    /** One table cell: percentage with covered/total counts. */
    const cell = (m: (typeof METRICS)[number]) =>
      `${s.totals[m].pct.toFixed(2)}% (${s.totals[m].covered}/${s.totals[m].total})`;
    console.log(`| ${name} | ${s.files} | ${cell('lines')} | ${cell('branches')} | ${cell('functions')} | ${cell('statements')} |`);
  }
  const untouched = scopes[0]?.s.untouched ?? [];
  console.log(`\nFiles with no covered line (${untouched.length}): ${untouched.join(', ') || 'none'}`);
}

if (require.main === module) main();
