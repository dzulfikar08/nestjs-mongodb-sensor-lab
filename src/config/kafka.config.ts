import { registerAs } from '@nestjs/config';
import { flag, int, oneOf, optional, required } from './env.js';

// The Kafka path (README "Kafka and Flink"): gateways -> Mosquitto -> the bridge
// (src/bridge.ts) -> topic sensorgrid.telegrams -> ingest (INGEST_SOURCE=kafka), which
// stores readings and publishes them to sensorgrid.readings -> the Flink job
// (flink/) -> sensorgrid.room-stats and sensorgrid.alerts -> this app again
// (KAFKA_RESULTS=1), which keeps them in MongoDB for the API.
export const kafkaConfig = registerAs('kafka', () => {
  const ingest =
    oneOf(
      process.env,
      'INGEST_SOURCE',
      ['mqtt', 'amqp', 'kafka'] as const,
      'mqtt',
    ) === 'kafka';
  const consumeResults = flag(process.env, 'KAFKA_RESULTS', false);
  const brokers = optional(process.env, 'KAFKA_BROKERS');
  const saslUsername = optional(process.env, 'KAFKA_SASL_USERNAME');
  const tlsCaFile = optional(process.env, 'KAFKA_TLS_CA_FILE');
  const registryUrl = optional(process.env, 'SCHEMA_REGISTRY_URL');
  const registryUser = optional(process.env, 'SCHEMA_REGISTRY_USERNAME');
  return {
    // Required when something here uses Kafka, so a missing value stops the app
    // instead of ingesting nothing.
    brokers: (ingest || consumeResults
      ? required(process.env, 'KAFKA_BROKERS')
      : (brokers ?? '')
    )
      .split(',')
      .map((b) => b.trim())
      .filter(Boolean),
    clientId: optional(process.env, 'KAFKA_CLIENT_ID') ?? 'sensorgrid',
    // Authentication and encryption, as on k3s (k8s/overlays/kafka); docker compose and
    // the benchmarks use neither. A username turns on SASL (SCRAM-SHA-512 unless
    // KAFKA_SASL_MECHANISM says otherwise) and needs KAFKA_SASL_PASSWORD. TLS is on when
    // KAFKA_TLS=1 or a CA file is given: KAFKA_TLS_CA_FILE is the PEM CA to trust
    // instead of the system's (the brokers' certificates are from the lab's own CA).
    sasl: saslUsername
      ? {
          mechanism: oneOf(
            process.env,
            'KAFKA_SASL_MECHANISM',
            ['SCRAM-SHA-512', 'SCRAM-SHA-256', 'PLAIN'] as const,
            'SCRAM-SHA-512',
          ),
          username: saslUsername,
          password: required(process.env, 'KAFKA_SASL_PASSWORD'),
        }
      : undefined,
    tls: flag(process.env, 'KAFKA_TLS', tlsCaFile !== undefined),
    tlsCaFile,
    // A Confluent-compatible schema registry (Karapace on k3s): the readings, room stats
    // and alerts are then Avro (schemas/), registered under <topic>-value. Unset: JSON,
    // as in docker compose and the benchmarks. SCHEMA_REGISTRY_CA_FILE is a PEM CA to
    // trust for an https URL (applied on Bun, which the image runs; on Node use
    // NODE_EXTRA_CA_CERTS).
    schemaRegistry: registryUrl
      ? {
          url: registryUrl.replace(/\/+$/, ''),
          username: registryUser,
          password: registryUser
            ? required(process.env, 'SCHEMA_REGISTRY_PASSWORD')
            : undefined,
          caFile: optional(process.env, 'SCHEMA_REGISTRY_CA_FILE'),
        }
      : undefined,
    telegramsTopic:
      optional(process.env, 'KAFKA_TELEGRAMS_TOPIC') ?? 'sensorgrid.telegrams',
    // Readings the ingest decoded, for stream processing. Empty: not published.
    readingsTopic:
      process.env.KAFKA_READINGS_TOPIC === undefined
        ? 'sensorgrid.readings'
        : (optional(process.env, 'KAFKA_READINGS_TOPIC') ?? ''),
    roomStatsTopic:
      optional(process.env, 'KAFKA_ROOM_STATS_TOPIC') ??
      'sensorgrid.room-stats',
    alertsTopic:
      optional(process.env, 'KAFKA_ALERTS_TOPIC') ?? 'sensorgrid.alerts',
    // Consumer groups: the ingest pods share the telegrams' partitions; the results
    // consumer is a separate group, so it reads every result whatever ingest does.
    ingestGroup:
      optional(process.env, 'KAFKA_INGEST_GROUP') ?? 'sensorgrid-ingest',
    resultsGroup:
      optional(process.env, 'KAFKA_RESULTS_GROUP') ?? 'sensorgrid-results',
    // Telegrams handed to the processor and not yet stored, per instance. While one
    // batch is being written the next one fills, up to this many, so it also caps the
    // batch size. 0 = 10 x INGEST_BATCH: measured at 1,000 devices, 2 x batch drained a
    // backlog at ~39,000/s and 10 x at ~110,000/s (docs/kafka-flink-writeup.md). More in
    // flight also means more redelivered after a crash (MongoDB's dedupe key drops them).
    inFlight: int(process.env, 'KAFKA_IN_FLIGHT', 0),
    // Store room stats and alerts from the Flink job (sensorgrid.room-stats,
    // sensorgrid.alerts) in MongoDB.
    consumeResults,
  };
});

export type KafkaConfig = ReturnType<typeof kafkaConfig>;
