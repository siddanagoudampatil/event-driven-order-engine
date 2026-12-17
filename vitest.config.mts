// Vitest configuration: the unit and integration projects, source-condition resolution and coverage settings.

import { defineConfig } from 'vitest/config';

/**
 * Test files resolve package.json "imports" (#src/*, #test/*, #scripts/*) to the TypeScript sources
 * through the "source" condition (https://vite.dev/config/ssr-options#ssr-resolve-conditions).
 * Vitest appends its own default conditions. Inline projects do not inherit this from the root
 * config, so each project sets it.
 *
 * globalSetup files are loaded outside this environment, and no documented resolve option reaches
 * them, so test/integration/globalSetup.ts imports src/ with a relative path instead (the single
 * exception in scripts/importGuard.ts).
 */
const sourceConditions = { ssr: { resolve: { conditions: ['source'] } } };

export default defineConfig({
  test: {
    // Integration files each create their own tables; running files one at a time keeps the
    // concurrency test from competing with other suites for LocalStack. Unit tests are fast.
    fileParallelism: false,
    // `npm run coverage`. Measured files: src/ and scripts/, every eligible file included even if no
    // test loads it (it then counts as 0%). test/, generated output and dependencies are excluded.
    // No thresholds: coverage is reported, not enforced.
    coverage: {
      provider: 'v8',
      include: ['src/**/*.{ts,mts,cts,js,mjs,cjs}', 'scripts/**/*.{ts,mts,cts,js,mjs,cjs}'],
      exclude: ['test/**', 'dist/**', 'coverage/**', 'node_modules/**', '**/*.d.ts'],
      reporter: ['text', 'json-summary', 'json'],
      reportsDirectory: 'coverage',
    },
    projects: [
      {
        ...sourceConditions,
        test: {
          name: 'unit',
          include: ['test/unit/**/*.test.ts'],
          environment: 'node',
        },
      },
      {
        ...sourceConditions,
        test: {
          name: 'integration',
          include: ['test/integration/**/*.test.ts'],
          globalSetup: ['test/integration/globalSetup.ts'],
          environment: 'node',
          testTimeout: 60_000,
          hookTimeout: 60_000,
        },
      },
    ],
  },
});
