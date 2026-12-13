import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    // Integration files each create their own tables; running files one at a time keeps the
    // concurrency test from competing with other suites for LocalStack. Unit tests are fast.
    fileParallelism: false,
    projects: [
      {
        test: {
          name: 'unit',
          include: ['test/unit/**/*.test.ts'],
          environment: 'node',
        },
      },
      {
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
