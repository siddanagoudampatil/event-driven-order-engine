/**
 * Unit tests for the import-path guard (scripts/importGuard.ts), including a check of this
 * repository itself.
 */

import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { ALLOWED_PARENT_RELATIVE, checkFile, findImportViolations, formatViolations } from '#scripts/importGuard';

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

  it('exempts only test/integration/globalSetup.ts importing ../../src/config', () => {
    expect(ALLOWED_PARENT_RELATIVE).toEqual({ 'test/integration/globalSetup.ts': ['../../src/config'] });
    const allowedImport = "import { loadConfig } from '../../src/config';";

    // The exempt file and specifier pass.
    expect(checkFile('test', 'test/integration/globalSetup.ts', allowedImport)).toEqual([]);

    // The same specifier from any other file still fails.
    for (const other of ['test/integration/harness.ts', 'test/unit/config.test.ts', 'test/integration/globalSetup.mts']) {
      expect(checkFile('test', other, allowedImport)).toEqual([
        { line: 1, specifier: '../../src/config', rule: 'parent-relative' },
      ]);
    }

    // Any other parent-relative specifier in the exempt file still fails.
    expect(checkFile('test', 'test/integration/globalSetup.ts', "import { x } from '../../src/types';")).toEqual([
      { line: 1, specifier: '../../src/types', rule: 'parent-relative' },
    ]);
  });

  it('src, test and scripts in this repository pass the guard', () => {
    const violations = findImportViolations(join(__dirname, '..', '..'));
    expect(violations, formatViolations(violations)).toEqual([]);
  });
});
