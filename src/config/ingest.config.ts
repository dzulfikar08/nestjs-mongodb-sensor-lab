import { registerAs } from '@nestjs/config';
import { flag, int, oneOf, optional, required } from './env.js';

// Every ingest setting, in one place. The defaults are what the app should run with;
// the other values exist so the benchmarks in bench/ can compare them.
export const ingestConfig = registerAs('ingest', () => {
  const dedupe = oneOf(
    process.env,
    'INGEST_DEDUPE',
    ['none', 'memory', 'key'],
    'none',
  );
  // mqtt: subscribe to the broker at MQTT_URL (the default, what bench/ measured).
  // amqp: consume a durable RabbitMQ queue that gateways fill through its MQTT plugin.
  // kafka: consume the telegrams topic the MQTT-to-Kafka bridge fills (kafka.config.ts).
  const source = oneOf(
    process.env,
    'INGEST_SOURCE',
    ['mqtt', 'amqp', 'kafka'],
    'mqtt',
  );
  const batchSize = int(process.env, 'INGEST_BATCH', 500, 1);
  return {
    source,
    // Required with amqp, so a missing URL stops the app instead of ingesting nothing.
    amqpUrl: source === 'amqp' ? required(process.env, 'AMQP_URL') : undefined,
    amqpQueue: optional(process.env, 'AMQP_QUEUE') ?? 'sensorgrid.telegrams',
    // Unacknowledged messages RabbitMQ lets this consumer hold. Each one is acked only
    // once its batch is stored, so a prefetch below the batch size means a batch never
    // fills: every flush waits INGEST_FLUSH_MS and throughput is capped at prefetch per
    // flush window. It also caps how big the next batch grows while one is written, and
    // so how many readings MongoDB commits per device bucket: measured (README,
    // "RabbitMQ ingest"), 2 batches drained about 16,000 telegrams/s, 10 batches 34,700
    // to 45,600, 20 batches 48,000 to 60,000; 40 sometimes stalled the quorum queue. The price: more redelivered
    // duplicates after a crash (INGEST_DEDUPE=key drops them).
    amqpPrefetch: int(process.env, 'AMQP_PREFETCH', 10 * batchSize, 1),
    // No broker URL: the HTTP API runs without ingest (the e2e tests do this).
    mqttUrl: optional(process.env, 'MQTT_URL'),
    // Set: a persistent session under this client id; the broker queues while we're down.
    mqttClientId: optional(process.env, 'MQTT_CLIENT_ID'),
    // Set: instances in the same group share the telegrams (MQTT shared subscription).
    mqttShareGroup: optional(process.env, 'MQTT_SHARE_GROUP'),
    // MQTT: readings buffered or being written (telegrams decoded but not yet stored) before the
    // listener stops reading from the broker; it reads again at half. Acking on receipt,
    // nothing else bounds them: under a load the event loop or MongoDB can't keep up
    // with, they grew to 1.75 GB (README "Load: what breaks first"). Paused, the broker
    // keeps the rest in its queue, where they are counted and, if it overflows, dropped
    // visibly. 100 batches by default: a 600,000-telegram drain (bench-kafka.ts) peaked
    // between 25,000 and 30,000 and must never pause (README). 0 turns it off. AMQP and
    // Kafka are bounded by AMQP_PREFETCH and KAFKA_IN_FLIGHT.
    mqttMaxPending: int(process.env, 'INGEST_MAX_PENDING', 100 * batchSize),
    // receipt: mqtt.js acks on arrival (a crash loses the batch buffer).
    // after-write: acks once the batch is stored (a crash redelivers; see bench/README.md).
    ack: oneOf(
      process.env,
      'INGEST_ACK',
      ['receipt', 'after-write'],
      'receipt',
    ),
    batchSize,
    flushMs: int(process.env, 'INGEST_FLUSH_MS', 1000, 1),
    // Sort each batch by device before the insert (fewer time-series bucket writes).
    sortBatches: flag(process.env, 'INGEST_SORT', true),
    // Keep each device's latest values on its document.
    updateLastSeen: flag(process.env, 'INGEST_LAST_SEEN', true),
    // List radios no tenant has commissioned in discovered_devices (GET /ingest/discovered).
    discovered: flag(process.env, 'INGEST_DISCOVERED', true),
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
