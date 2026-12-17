import { defineConfig } from 'vitest/config';

export default defineConfig({
  resolve: { tsconfigPaths: true },
  test: {
    globals: true,
    root: './',
    include: ['**/*.e2e-spec.ts'],
    // Set before AppModule is imported: config is read when the module loads.
    env: {
      MONGODB_URI: 'mongodb://127.0.0.1:27018/sensorgrid_test',
      ADMIN_TOKEN: 'test-admin',
      MQTT_URL: '', // the HTTP API only; no broker needed
    },
  },
});
