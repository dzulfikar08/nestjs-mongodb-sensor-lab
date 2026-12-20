// Preloaded by `bun run test:e2e`, before AppModule is imported: config is read
// when the module loads. Its own database, dropped by the test.
process.env.MONGODB_URI = 'mongodb://127.0.0.1:27018/sensorgrid_test';
process.env.ADMIN_TOKEN = 'test-admin';
process.env.MQTT_URL = ''; // the HTTP API only; no broker needed
