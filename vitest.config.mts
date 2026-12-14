import { defineConfig } from 'vitest/config';

/**
 * Resolve package.json "imports" (#src/*, #test/*, #scripts/*) to the TypeScript sources.
 * - ssr: test files. Vitest appends its own defaults (node, development|production).
 * - __vitest__: Vitest's internal environment that loads globalSetup files. Setting conditions there
 *   replaces its defaults, so Vite's server defaults (module, node, development|production) are
 *   repeated here. vite is not a direct dependency, so they are not imported from it.
 */
const sourceConditions = {
  ssr: { resolve: { conditions: ['source'] } },
  environments: { __vitest__: { resolve: { conditions: ['source', 'module', 'node', 'development|production'] } } },
};

export default defineConfig({
  ...sourceConditions,
  test: {
    // Integration files each create their own tables; running files one at a time keeps the
    // concurrency test from competing with other suites for LocalStack. Unit tests are fast.
    fileParallelism: false,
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
