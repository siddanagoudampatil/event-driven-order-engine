import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { checkFile, findImportViolations, formatViolations } from '#scripts/importGuard';

describe('import path guard', () => {
  it('flags parent-relative specifiers in every import form, and test/script aliases in src only', () => {
    const sample = [
      "import { a } from '../a';",
      "import type { B } from '../../b';",
      "export { c } from '../c';",
      "export * from '../d';",
      "import e = require('../e');",
      "type F = typeof import('../f');",
      "const g = await import('../g');",
      "const h = require('../h');",
      "vi.mock('../i');",
      "import { ok } from './same-folder';",
      "import { alias } from '#src/config';",
      "import { t } from '#test/integration/localstackGate';",
      "// import { inComment } from '../comment';",
      "const fixture = readFileSync('../fixtures/data.json');",
      "const path = '../not-a-module';",
    ].join('\n');

    const inTest = checkFile('test', 'sample.ts', sample);
    expect(inTest.map((v) => v.specifier)).toEqual([
      '../a', '../../b', '../c', '../d', '../e', '../f', '../g', '../h', '../i',
    ]);
    expect(inTest.every((v) => v.rule === 'parent-relative')).toBe(true);

    const inSrc = checkFile('src', 'sample.ts', sample);
    expect(inSrc.filter((v) => v.rule === 'src-imports-test-or-scripts')).toEqual([
      { line: 12, specifier: '#test/integration/localstackGate', rule: 'src-imports-test-or-scripts' },
    ]);

    expect(formatViolations([{ file: 'src/x.ts', line: 3, specifier: '../y', rule: 'parent-relative' }])).toContain(
      "src/x.ts:3  '../y'",
    );
  });

  it('src, test and scripts in this repository pass the guard', () => {
    const violations = findImportViolations(join(__dirname, '..', '..'));
    expect(violations, formatViolations(violations)).toEqual([]);
  });
});
