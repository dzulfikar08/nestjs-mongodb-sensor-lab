import {
  Inject,
  Injectable,
  Logger,
  OnApplicationBootstrap,
  OnApplicationShutdown,
} from '@nestjs/common';
import { connect, MqttClient } from 'mqtt';
import { holdAcks } from '@/common/mqtt-acks.js';
import { pauseReads } from '@/common/mqtt-pause.js';
import { ingestConfig, type IngestConfig } from '@/config/ingest.config.js';
import { TELEGRAM_TOPIC } from './telegram.js';
import { TelegramProcessor } from './telegram-processor.js';

@Injectable()
export class MqttListener
  implements OnApplicationBootstrap, OnApplicationShutdown
{
  private readonly log = new Logger(MqttListener.name);
  private client?: MqttClient;

  constructor(
    private readonly processor: TelegramProcessor,
    @Inject(ingestConfig.KEY) private readonly config: IngestConfig,
  ) {}

  onApplicationBootstrap() {
    const { mqttUrl: url, mqttClientId, mqttShareGroup: group } = this.config;
    // INGEST_SOURCE=amqp: AmqpConsumer reads RabbitMQ instead, and MQTT_URL only tells
    // the simulator where gateways publish.
    if (this.config.source !== 'mqtt') return;
    if (!url) {
      this.log.warn('MQTT_URL not set: ingest is off');
      return;
    }
    // A fixed client id with clean: false is a persistent session: while the
    // ingest is down the broker queues QoS 1 telegrams for it.
    const clientId = mqttClientId ?? `sensorgrid-${process.pid}`;
    // Several instances in one share group split the telegrams between them.
    const topic = group ? `$share/${group}/${TELEGRAM_TOPIC}` : TELEGRAM_TOPIC;
    const client = connect(url, {
      clientId,
      clean: !mqttClientId,
      reconnectPeriod: 2000,
    });
    this.client = client;
    client.on('connect', (ack) => {
      this.log.log(`connected to ${url} as ${clientId}, subscribing ${topic}`);
      // A resumed session still has its subscription.
      if (!ack.sessionPresent) client.subscribe(topic, { qos: 1 });
    });
    client.on('error', (err) => this.log.error(err.message));

    const ackAfterWrite = this.config.ack === 'after-write';
    const written = new Map<number, Promise<void>>();
    // Holds each PUBACK until the telegram is stored (src/common/mqtt-acks.ts).
    if (ackAfterWrite) holdAcks(client, written);
    // Stops reading while too many readings wait to be stored (INGEST_MAX_PENDING) and
    // reads again at half, checked after every batch (src/common/mqtt-pause.ts).
    const max = this.config.mqttMaxPending;
    const stats = this.processor.stats;
    if (max)
      this.processor.onBatchDone = pauseReads(
        client,
        () => this.processor.waiting,
        max,
        {
          paused: () => {
            stats.readPauses++;
            this.log.warn(
              `${this.processor.waiting} readings waiting to be stored: stopped reading MQTT until half of them are`,
            );
          },
          resumed: (ms) => {
            stats.readPausedMs += ms;
            this.log.log(`reading MQTT again after ${ms} ms`);
          },
        },
      );
    client.on('message', (topic, payload, packet) => {
      const gatewayId = topic.split('/')[1];
      const done = this.processor.handle(gatewayId, payload);
      if (ackAfterWrite && packet.messageId !== undefined)
        written.set(packet.messageId, done);
      else done.catch(() => {}); // the processor logs failed batches
    });
  }

  async onApplicationShutdown() {
    await this.client?.endAsync();
  }
}
