import {
  Inject,
  Injectable,
  Logger,
  OnApplicationBootstrap,
  OnModuleDestroy,
} from '@nestjs/common';
import {
  ConsumeLoop,
  createConsumer,
  type KafkaMessage,
} from '@/common/kafka.js';
import { ingestConfig, type IngestConfig } from '@/config/ingest.config.js';
import { kafkaConfig, type KafkaConfig } from '@/config/kafka.config.js';
import { TelegramProcessor } from './telegram-processor.js';

// INGEST_SOURCE=kafka: the ingest pods are one consumer group on sensorgrid.telegrams,
// so Kafka splits the topic's partitions between them (the bridge keys telegrams by
// device, so one device's telegrams stay in order on one partition).
//
// Kafka has no per-message ack: a consumer commits an offset, "everything before this
// is done", per partition. Telegrams finish out of order (a dropped one at once, a
// stored one when its batch is written), so ConsumeLoop (src/common/kafka.ts) commits
// each partition only up to the last offset below which every telegram is done. A
// crash redelivers from the committed offset: telegrams stored but not yet committed
// come back as duplicates (INGEST_DEDUPE=key drops them). A failed batch makes the loop
// consume again from the committed offsets, which redelivers it.
@Injectable()
export class KafkaConsumer implements OnApplicationBootstrap, OnModuleDestroy {
  private readonly log = new Logger(KafkaConsumer.name);
  private loop?: ConsumeLoop;

  constructor(
    private readonly processor: TelegramProcessor,
    @Inject(ingestConfig.KEY) private readonly ingest: IngestConfig,
    @Inject(kafkaConfig.KEY) private readonly kafka: KafkaConfig,
  ) {}

  onApplicationBootstrap() {
    if (this.ingest.source !== 'kafka') return;
    const { clientId, ingestGroup, telegramsTopic } = this.kafka;
    this.loop = new ConsumeLoop(
      createConsumer(this.kafka, `${clientId}-ingest`, ingestGroup),
      [telegramsTopic],
      (msg) => this.processor.handle(gatewayOf(msg), msg.value ?? ''),
      {
        // KAFKA_IN_FLIGHT plays AMQP_PREFETCH's part: how many telegrams can wait for
        // their batch at once (kafka.config.ts has why 10 batches).
        concurrency: this.kafka.inFlight || 10 * this.ingest.batchSize,
        // Not per partition: the telegrams of a partition must be able to wait for the
        // same batch together. Commits still go in offset order.
        ordering: 'none',
      },
      this.log,
    );
    this.loop.start();
  }

  // Before the processor's own shutdown: stop fetching, write the telegrams already
  // fetched, and commit them, so they aren't redelivered as duplicates.
  async onModuleDestroy() {
    await this.loop?.stop(() => this.processor.flush());
  }
}

// The bridge puts the MQTT topic's gateway id in a header.
export function gatewayOf(msg: Pick<KafkaMessage, 'headers'>): string {
  return msg.headers.get('gateway') || 'unknown';
}
