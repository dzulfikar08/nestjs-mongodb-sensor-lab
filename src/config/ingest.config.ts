import { registerAs } from '@nestjs/config';
import { flag, int, oneOf, optional } from './env.js';

// Every ingest setting, in one place. The defaults are what the app should run with;
// the other values exist so the benchmarks in bench/ can compare them.
export const ingestConfig = registerAs('ingest', () => {
  const dedupe = oneOf(
    process.env,
    'INGEST_DEDUPE',
    ['none', 'memory', 'key'],
    'none',
  );
  return {
    // No broker URL: the HTTP API runs without ingest (the e2e tests do this).
    mqttUrl: optional(process.env, 'MQTT_URL'),
    // Set: a persistent session under this client id; the broker queues while we're down.
    mqttClientId: optional(process.env, 'MQTT_CLIENT_ID'),
    // Set: instances in the same group share the telegrams (MQTT shared subscription).
    mqttShareGroup: optional(process.env, 'MQTT_SHARE_GROUP'),
    // receipt: mqtt.js acks on arrival (a crash loses the batch buffer).
    // after-write: acks once the batch is stored (a crash redelivers; see bench/README.md).
    ack: oneOf(
      process.env,
      'INGEST_ACK',
      ['receipt', 'after-write'],
      'receipt',
    ),
    batchSize: int(process.env, 'INGEST_BATCH', 500, 1),
    flushMs: int(process.env, 'INGEST_FLUSH_MS', 1000, 1),
    // Sort each batch by device before the insert (fewer time-series bucket writes).
    sortBatches: flag(process.env, 'INGEST_SORT', true),
    // Keep each device's latest values on its document.
    updateLastSeen: flag(process.env, 'INGEST_LAST_SEEN', true),
    // direct: into the time series. landing: a plain collection, compacted later.
    mode: oneOf(process.env, 'INGEST_MODE', ['direct', 'landing'], 'direct'),
    // Landing mode: compact every N ms (0 = only through POST /ingest/compact).
    compactMs: int(process.env, 'COMPACT_MS', 0),
    // Duplicates from several gateways: none, memory (per instance) or key (unique key in MongoDB).
    dedupe,
    // memory: same payload within this window. key: the time slot in the key.
    dedupeMs: int(
      process.env,
      'INGEST_DEDUPE_MS',
      dedupe === 'key' ? 1000 : 2000,
      1,
    ),
  };
});

export type IngestConfig = ReturnType<typeof ingestConfig>;
