// Preloaded by `bun run test:e2e:kafka`, before AppModule is imported (config is read
// when the module loads). The Kafka path against a real broker: E2E_KAFKA_BROKERS,
// e.g. 127.0.0.1:9095 with `docker compose --profile kafka up -d kafka`. Topics and
// groups get a per-run suffix, so runs never see each other's messages.
const brokers = process.env.E2E_KAFKA_BROKERS;
if (!brokers)
  throw new Error(
    'E2E_KAFKA_BROKERS must be set (docker compose --profile kafka up -d kafka; 127.0.0.1:9095)',
  );
const run = `e2e-${Date.now().toString(36)}`;
process.env.MONGODB_URI = (
  process.env.E2E_MONGODB_URI ?? 'mongodb://127.0.0.1:27018/sensorgrid_test'
).replace(/\/[^/?]*(\?|$)/, '/sensorgrid_kafka_test$1');
process.env.ADMIN_TOKEN = 'test-admin';
process.env.MQTT_URL = '';
process.env.INGEST_SOURCE = 'kafka';
process.env.INGEST_DEDUPE = 'key';
process.env.INGEST_FLUSH_MS = '100';
process.env.KAFKA_BROKERS = brokers;
process.env.KAFKA_RESULTS = '1';
process.env.KAFKA_CLIENT_ID = run;
process.env.KAFKA_TELEGRAMS_TOPIC = `${run}.telegrams`;
process.env.KAFKA_READINGS_TOPIC = `${run}.readings`;
process.env.KAFKA_ROOM_STATS_TOPIC = `${run}.room-stats`;
process.env.KAFKA_ALERTS_TOPIC = `${run}.alerts`;
process.env.KAFKA_INGEST_GROUP = `${run}-ingest`;
process.env.KAFKA_RESULTS_GROUP = `${run}-results`;
// Avro through a schema registry (Karapace in CI), else JSON.
if (process.env.E2E_SCHEMA_REGISTRY_URL)
  process.env.SCHEMA_REGISTRY_URL = process.env.E2E_SCHEMA_REGISTRY_URL;
