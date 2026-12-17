/**
 * Import-path guard for src/, test/ and scripts/:
 * - no parent-relative module specifiers ('../x'): modules in other folders are imported through
 *   package.json "imports" aliases (#src/*, #test/*, #scripts/*); same-folder './x' is fine;
 * - production code (src/) must not import the source-only #test/* or #scripts/* aliases.
 * One parent-relative import is allowed, by exact file and specifier: see ALLOWED_PARENT_RELATIVE.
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
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { dirname, join, relative } from 'node:path';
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

/** One forbidden import: where it is, what it imports and which rule it breaks. */
export interface Violation {
  readonly file: string;
  readonly line: number;
  readonly specifier: string;
  readonly rule: 'parent-relative' | 'src-imports-test-or-scripts' | 'exempt-import-chain-uses-alias';
}

/**
 * The only allowed parent-relative imports, by exact file (relative to the repository root) and
 * exact specifier. Vitest loads globalSetup files in its own module environment. None of Vite's
 * documented resolve options (resolve.conditions, ssr.resolve.conditions,
 * ssr.resolve.externalConditions) reach it, so '#src/*' would resolve to dist/ there, or fail
 * without a build. The target and everything it imports relatively must not use '#' aliases, which
 * findImportViolations also checks.
 */
export const ALLOWED_PARENT_RELATIVE: Readonly<Record<string, readonly string[]>> = {
  'test/integration/globalSetup.ts': ['../../src/config'],
};

/** Whether a specifier climbs out of its folder ('..' or '../...'). */
export const isParentRelative = (specifier: string): boolean => specifier === '..' || specifier.startsWith('../');
/** Whether a specifier uses the #test/* or #scripts/* alias, which only exist in source checkouts. */
const isSourceOnlyAlias = (specifier: string): boolean => /^#(?:test|scripts)(?:\/|$)/.test(specifier);

/** Every module specifier in one file, with its 1-based line. */
export function moduleSpecifiers(fileName: string, text: string): { specifier: string; line: number }[] {
  const source = ts.createSourceFile(fileName, text, ts.ScriptTarget.Latest, true);
  const found: { specifier: string; line: number }[] = [];
  /** Records a string-literal specifier with its line. */
  const add = (node: ts.Node | undefined) => {
    if (node !== undefined && ts.isStringLiteralLike(node)) {
      found.push({ specifier: node.text, line: source.getLineAndCharacterOfPosition(node.getStart()).line + 1 });
    }
  };
  /** Walks the syntax tree and records the specifier of every import form the guard checks. */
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

/** Every source file under `dir`, recursively, excluding declaration files. */
function listFiles(dir: string): string[] {
  return readdirSync(dir, { recursive: true, withFileTypes: true })
    .filter((e) => e.isFile() && SOURCE_EXTENSIONS.test(e.name) && !e.name.endsWith('.d.ts'))
    .map((e) => join(e.parentPath, e.name))
    .sort();
}

/**
 * Violations in one file. `file` is the path relative to the repository root (with '/'), and `dir`
 * is the checked top-level directory it belongs to.
 */
export function checkFile(dir: string, file: string, text: string): Omit<Violation, 'file'>[] {
  const found: Omit<Violation, 'file'>[] = [];
  const allowed = ALLOWED_PARENT_RELATIVE[file] ?? [];
  for (const { specifier, line } of moduleSpecifiers(file, text)) {
    if (isParentRelative(specifier)) {
      if (!allowed.includes(specifier)) found.push({ line, specifier, rule: 'parent-relative' });
    }
    else if (dir === 'src' && isSourceOnlyAlias(specifier)) found.push({ line, specifier, rule: 'src-imports-test-or-scripts' });
  }
  return found;
}

/** Resolves a relative specifier to an existing .ts file (or directory index), or undefined. */
function resolveRelative(fromFile: string, specifier: string): string | undefined {
  const base = join(dirname(fromFile), specifier);
  return [`${base}.ts`, join(base, 'index.ts')].find((candidate) => existsSync(candidate));
}

/**
 * An allowed parent-relative import is only safe while its target, and every module that target
 * imports relatively, uses no '#' alias. Walks that chain and reports any alias it finds.
 */
function checkExemptChains(root: string): Violation[] {
  const violations: Violation[] = [];
  for (const [file, specifiers] of Object.entries(ALLOWED_PARENT_RELATIVE)) {
    const pending = specifiers.map((s) => resolveRelative(join(root, file), s));
    const seen = new Set<string>();
    while (pending.length > 0) {
      const target = pending.pop();
      if (target === undefined || seen.has(target)) continue;
      seen.add(target);
      for (const { specifier, line } of moduleSpecifiers(target, readFileSync(target, 'utf8'))) {
        if (specifier.startsWith('#')) {
          violations.push({ file: toRepoPath(root, target), line, specifier, rule: 'exempt-import-chain-uses-alias' });
        } else if (specifier.startsWith('.')) {
          pending.push(resolveRelative(target, specifier));
        }
      }
    }
  }
  return violations;
}

/** `file` relative to `root`, with forward slashes on every platform. */
const toRepoPath = (root: string, file: string): string => relative(root, file).split('\\').join('/');

/** All violations under the checked directories of `root`. */
export function findImportViolations(root: string): Violation[] {
  const violations: Violation[] = [];
  for (const dir of CHECKED_DIRS) {
    for (const file of listFiles(join(root, dir))) {
      const repoPath = toRepoPath(root, file);
      for (const v of checkFile(dir, repoPath, readFileSync(file, 'utf8'))) violations.push({ file: repoPath, ...v });
    }
  }
  return [...violations, ...checkExemptChains(root)];
}

/** The error report printed when the guard fails: one line per violation, with the rule it breaks. */
export function formatViolations(violations: readonly Violation[]): string {
  const why: Record<Violation['rule'], string> = {
    'parent-relative': "parent-relative; use #src/*, #test/* or #scripts/*",
    'src-imports-test-or-scripts': 'src/ must not import test or script code',
    'exempt-import-chain-uses-alias': 'imported by an allowed relative import, so it must not use # aliases',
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
