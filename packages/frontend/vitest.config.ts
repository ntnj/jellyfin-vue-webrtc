import { defineConfig } from 'vitest/config';

// Transport tests use platform APIs without loading the SPA's build plugins.
export default defineConfig({
  test: { environment: 'node' }
});
