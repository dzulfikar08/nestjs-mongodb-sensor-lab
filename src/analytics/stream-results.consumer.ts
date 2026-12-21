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
import { kafkaConfig, type KafkaConfig } from '@/config/kafka.config.js';
import { AnalyticsService } from './analytics.service.js';
import { parseAlert, parseRoomStats } from './events.js';

// KAFKA_RESULTS=1: stores what the Flink job writes (room stats, alerts) in MongoDB for
// the API. Its own consumer group, so every instance with it on shares the partitions.
@Injectable()
export class StreamResultsConsumer
  implements OnApplicationBootstrap, OnModuleDestroy
{
  private readonly log = new Logger(StreamResultsConsumer.name);
  private loop?: ConsumeLoop;
  readonly stats = { roomStats: 0, alerts: 0, invalid: 0 };

  constructor(
    private readonly analytics: AnalyticsService,
    @Inject(kafkaConfig.KEY) private readonly kafka: KafkaConfig,
  ) {}

  onApplicationBootstrap() {
    if (!this.kafka.consumeResults) return;
    const { clientId, resultsGroup, roomStatsTopic, alertsTopic } = this.kafka;
    this.loop = new ConsumeLoop(
      createConsumer(this.kafka, `${clientId}-results`, resultsGroup),
      [roomStatsTopic, alertsTopic],
      (msg) => this.handle(msg),
      // In order per partition: an alert's "closed" must not overtake its "open".
      { concurrency: 16, ordering: 'partition' },
      this.log,
    );
    this.loop.start();
  }

  async handle(msg: KafkaMessage) {
    const value = msg.value ?? '';
    if (msg.topic === this.kafka.roomStatsTopic) {
      const e = parseRoomStats(value);
      if (!e) return this.skip(msg);
      await this.analytics.saveRoomStats(e);
      this.stats.roomStats++;
    } else {
      const e = parseAlert(value);
      if (!e) return this.skip(msg);
      await this.analytics.saveAlert(e);
      this.stats.alerts++;
    }
  }

  private skip(msg: KafkaMessage) {
    this.stats.invalid++;
    this.log.warn(
      `skipped an invalid message at ${msg.topic}/${msg.partition}@${msg.offset}`,
    );
  }

  async onModuleDestroy() {
    await this.loop?.stop();
  }
}
