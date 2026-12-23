import {
  compatibilityPartitioner,
  Consumer,
  MessagesStreamFallbackModes,
  MessagesStreamModes,
  Producer,
  ProduceAcks,
  stringDeserializer,
  stringSerializer,
  type Message,
  type MessagesProcessOptions,
  type MessagesStream,
  type Serializer,
} from '@platformatic/kafka';
import { readFileSync } from 'node:fs';
import type { KafkaConfig } from '@/config/kafka.config.js';
import { errorDetail } from './errors.js';

const asIs: Serializer<Buffer> = (data) => data;

// Kafka's Java client partitioner: murmur2 of the key with the sign bit cleared. The
// library's default keeps the sign bit (murmur2 >>> 0), which put 479 of the lab's
// 1,000 device ids on a different partition than a Java, Kafka Streams or librdkafka
// (murmur2_random) producer would, splitting a device over two partitions if they
// ever write the same topic. Unkeyed messages still go round robin.
let unkeyed = 0;
export function javaPartitioner(key: Buffer | undefined): number {
  return key
    ? compatibilityPartitioner({} as never, key)
    : unkeyed++ & 0x7fffffff;
}

// TLS and SASL for every client, from KAFKA_TLS, KAFKA_TLS_CA_FILE and KAFKA_SASL_*
// (kafka.config.ts). Nothing when they're unset: plaintext, as in docker compose.
export function connectionOptions(config: KafkaConfig) {
  return {
    ...(config.tls && {
      tls: config.tlsCaFile ? { ca: readFileSync(config.tlsCaFile) } : {},
    }),
    ...(config.sasl && { sasl: config.sasl }),
  };
}

// String keys and headers, Buffer values (sent as they are).
// Idempotent with acks from every in-sync replica: a retried send can't write a
// message twice, and an acknowledged one survives a broker loss (with replicas). The
// short linger lets concurrent sends share a request.
export function createProducer(config: KafkaConfig, clientId: string) {
  return new Producer<string, Buffer, string, string>({
    clientId,
    bootstrapBrokers: config.brokers,
    ...connectionOptions(config),
    idempotent: true,
    acks: ProduceAcks.ALL,
    linger: 5,
    partitioner: (_message, key) => javaPartitioner(key),
    // Topics are created on purpose (README "Kafka and Flink"), not by a typo.
    autocreateTopics: false,
    serializers: {
      key: stringSerializer,
      value: asIs,
      headerKey: stringSerializer,
      headerValue: stringSerializer,
    },
  });
}

const asIsIn = (data?: string | Buffer) => data as Buffer;
export type KafkaMessage = Message<string, Buffer, string, string>;

export function createConsumer(
  config: KafkaConfig,
  clientId: string,
  groupId: string,
) {
  return new Consumer<string, Buffer, string, string>({
    clientId,
    groupId,
    bootstrapBrokers: config.brokers,
    ...connectionOptions(config),
    // How long a crashed member keeps its partitions before the others take them over
    // (the client's default is a minute; measured here: 1 min of no ingest after a
    // kill -9). A clean shutdown leaves the group at once and doesn't wait for this.
    sessionTimeout: 10_000,
    heartbeatInterval: 2_000,
    // How long a rebalance waits for members to finish what they hold: the ingest's
    // handlers wait at most one flush (INGEST_FLUSH_MS) plus a write.
    rebalanceTimeout: 30_000,
    deserializers: {
      key: stringDeserializer,
      value: asIsIn,
      headerKey: stringDeserializer,
      headerValue: stringDeserializer,
    },
  });
}

// Consumes topics with a handler until stop(). Offsets are committed by process(): per
// partition, up to the last offset below which every handler has finished, so a crash
// redelivers only what wasn't done. A handler that throws stops consuming: process()
// waits for the handlers running, and the loop consumes again from the committed
// offsets after a pause (the failed message and everything after it come again).
export class ConsumeLoop {
  private stream?: MessagesStream<string, Buffer, string, string>;
  private running?: Promise<void>;
  private stopping = false;

  constructor(
    private readonly consumer: Consumer<string, Buffer, string, string>,
    private readonly topics: string[],
    private readonly handler: (msg: KafkaMessage) => Promise<void>,
    private readonly options: MessagesProcessOptions,
    private readonly log: { log(m: string): void; error(m: string): void },
    private readonly retryMs = 2000,
  ) {}

  // In the background, so a broker that is down doesn't block startup.
  start() {
    this.running = this.run();
  }

  private async run() {
    while (!this.stopping) {
      try {
        this.stream = await this.consumer.consume({
          topics: this.topics,
          autocommit: false, // process() commits
          mode: MessagesStreamModes.COMMITTED,
          // A new group starts at the oldest message the topic still has.
          fallbackMode: MessagesStreamFallbackModes.EARLIEST,
          maxWaitTime: 500,
        });
        this.log.log(
          `consuming ${this.topics.join(', ')} as group ${this.consumer.groupId}`,
        );
        await this.stream.process(this.handler, this.options);
      } catch (err) {
        if (this.stopping) break;
        this.log.error(
          `${errorDetail(err)}; consuming again in ${this.retryMs} ms`,
        );
        await this.stream?.close().catch(() => {});
        await new Promise((r) => setTimeout(r, this.retryMs));
      }
    }
  }

  // Stops fetching. `drain` runs before waiting for the handlers (the ingest writes its
  // last batch there, so those telegrams are committed rather than redelivered).
  async stop(drain?: () => Promise<void>) {
    if (!this.running) return;
    this.stopping = true;
    const closed = this.stream?.close().catch(() => {});
    await new Promise((r) => setImmediate(r));
    await drain?.();
    await closed;
    await this.running.catch(() => {});
    await this.consumer.close(true).catch(() => {});
  }
}
