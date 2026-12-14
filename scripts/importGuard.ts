/**
 * Import-path guard for src/, test/ and scripts/:
 * - no parent-relative module specifiers ('../x'): modules in other folders are imported through
 *   package.json "imports" aliases (#src/*, #test/*, #scripts/*); same-folder './x' is fine;
 * - production code (src/) must not import the source-only #test/* or #scripts/* aliases.
 * Uses the TypeScript parser, so comments, strings and filesystem paths are never mistaken for
 * imports.
 *
 * Checked: import and export declarations (including `import type` and `export ... from`),
 * `import x = require('...')`, `import('...')` types, and calls with a literal first argument to
 * import(), require(), require.resolve(), vi.mock(), vi.doMock(), vi.importActual() and
 * vi.importMock().
 *
 * Run: npm run check:imports
 */
import { readdirSync, readFileSync } from 'node:fs';
import { join, relative } from 'node:path';
import ts from 'typescript';

export const CHECKED_DIRS = ['src', 'test', 'scripts'] as const;
const SOURCE_EXTENSIONS = /\.(?:[cm]?ts|[cm]?js|tsx|jsx)$/;
const MODULE_CALLS = new Set([
  'require',
  'require.resolve',
  'vi.mock',
  'vi.doMock',
  'vi.unmock',
  'vi.doUnmock',
  'vi.importActual',
  'vi.importMock',
]);

export interface Violation {
  readonly file: string;
  readonly line: number;
  readonly specifier: string;
  readonly rule: 'parent-relative' | 'src-imports-test-or-scripts';
}

export const isParentRelative = (specifier: string): boolean => specifier === '..' || specifier.startsWith('../');
const isSourceOnlyAlias = (specifier: string): boolean => /^#(?:test|scripts)(?:\/|$)/.test(specifier);

/** Every module specifier in one file, with its 1-based line. */
export function moduleSpecifiers(fileName: string, text: string): { specifier: string; line: number }[] {
  const source = ts.createSourceFile(fileName, text, ts.ScriptTarget.Latest, true);
  const found: { specifier: string; line: number }[] = [];
  const add = (node: ts.Node | undefined) => {
    if (node !== undefined && ts.isStringLiteralLike(node)) {
      found.push({ specifier: node.text, line: source.getLineAndCharacterOfPosition(node.getStart()).line + 1 });
    }
  };
  const visit = (node: ts.Node): void => {
    if (ts.isImportDeclaration(node) || ts.isExportDeclaration(node)) {
      add(node.moduleSpecifier);
    } else if (ts.isImportEqualsDeclaration(node) && ts.isExternalModuleReference(node.moduleReference)) {
      add(node.moduleReference.expression);
    } else if (ts.isImportTypeNode(node) && ts.isLiteralTypeNode(node.argument)) {
      add(node.argument.literal);
    } else if (ts.isCallExpression(node)) {
      const callee = node.expression;
      const name =
        callee.kind === ts.SyntaxKind.ImportKeyword ? 'import' : ts.isIdentifier(callee) || ts.isPropertyAccessExpression(callee) ? callee.getText(source) : '';
      if (name === 'import' || MODULE_CALLS.has(name)) add(node.arguments[0]);
    }
    ts.forEachChild(node, visit);
  };
  visit(source);
  return found;
}

function listFiles(dir: string): string[] {
  return readdirSync(dir, { recursive: true, withFileTypes: true })
    .filter((e) => e.isFile() && SOURCE_EXTENSIONS.test(e.name) && !e.name.endsWith('.d.ts'))
    .map((e) => join(e.parentPath, e.name))
    .sort();
}

/** Violations in one file; `dir` is the checked top-level directory it belongs to. */
export function checkFile(dir: string, file: string, text: string): Omit<Violation, 'file'>[] {
  const found: Omit<Violation, 'file'>[] = [];
  for (const { specifier, line } of moduleSpecifiers(file, text)) {
    if (isParentRelative(specifier)) found.push({ line, specifier, rule: 'parent-relative' });
    else if (dir === 'src' && isSourceOnlyAlias(specifier)) found.push({ line, specifier, rule: 'src-imports-test-or-scripts' });
  }
  return found;
}

/** All violations under the checked directories of `root`. */
export function findImportViolations(root: string): Violation[] {
  const violations: Violation[] = [];
  for (const dir of CHECKED_DIRS) {
    for (const file of listFiles(join(root, dir))) {
      for (const v of checkFile(dir, file, readFileSync(file, 'utf8'))) {
        violations.push({ file: relative(root, file).split('\\').join('/'), ...v });
      }
    }
  }
  return violations;
}

export function formatViolations(violations: readonly Violation[]): string {
  const why: Record<Violation['rule'], string> = {
    'parent-relative': "parent-relative; use #src/*, #test/* or #scripts/*",
    'src-imports-test-or-scripts': 'src/ must not import test or script code',
  };
  return [
    `${violations.length} import path violation(s) (see README, "Import paths"):`,
    ...violations.map((v) => `  ${v.file}:${v.line}  '${v.specifier}'  (${why[v.rule]})`),
  ].join('\n');
}

if (require.main === module) {
  const violations = findImportViolations(join(__dirname, '..'));
  if (violations.length > 0) {
    console.error(formatViolations(violations));
    process.exit(1);
  }
  console.log(`Import paths OK in ${CHECKED_DIRS.join(', ')}: no parent-relative specifiers, no test/script aliases in src.`);
}
