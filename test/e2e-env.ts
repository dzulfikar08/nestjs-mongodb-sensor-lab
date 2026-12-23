// Preloaded by `bun run test:e2e`, before AppModule is imported: config is read
// when the module loads. Its own database, dropped by the test. Its own variable, so
// a MONGODB_URI in the shell can never point it at a real one. CI sets E2E_MONGODB_URI.
process.env.MONGODB_URI =
  process.env.E2E_MONGODB_URI ?? 'mongodb://127.0.0.1:27018/sensorgrid_test';
process.env.ADMIN_TOKEN = 'test-admin';
process.env.MQTT_URL = ''; // the HTTP API only; no broker needed
// Low enough that the last test can reach it; the other tests stay well below.
process.env.RATE_LIMIT_PER_MIN = '300';
// The webhook test's receiver is a local http server; retries come fast.
process.env.WEBHOOKS_ALLOW_HTTP = '1';
process.env.WEBHOOKS_ALLOW_PRIVATE = '1';
process.env.WEBHOOKS_RETRY_BASE_MS = '50';
process.env.WEBHOOKS_POLL_MS = '100';
