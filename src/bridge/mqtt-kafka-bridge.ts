import {
  Inject,
  Injectable,
  Logger,
  OnApplicationBootstrap,
  OnApplicationShutdown,
} from '@nestjs/common';
import { readFileSync } from 'node:fs';
import { connect, type MqttClient } from 'mqtt';
import { createProducer } from '@/common/kafka.js';
import { errorDetail } from '@/common/errors.js';
import { holdAcks } from '@/common/mqtt-acks.js';
import { bridgeConfig, type BridgeConfig } from '@/config/bridge.config.js';
import { kafkaConfig, type KafkaConfig } from '@/config/kafka.config.js';
import { TELEGRAM_TOPIC } from '@/ingest/telegram.js';

// Gateways speak MQTT; Kafka has no MQTT listener. This forwards each telegram from the
// broker to the telegrams topic, as it is (bytes in, bytes out):
// - key: the sender's EURID, so one device's telegrams land on one partition, in order
//   (unparseable payloads get no key and still go through: the ingest counts them)
// - header "gateway": which gateway heard it (from the MQTT topic)
// The MQTT ack waits for Kafka's (all in-sync replicas), so a telegram is acknowledged
// to the broker only once Kafka has it; until then the broker keeps it. A failed send
// drops the MQTT connection, and the persistent session gets the unacked ones again.
// In production a Kafka Connect MQTT source or the broker's own Kafka integration
// (EMQX, HiveMQ) does this job; here it is ~100 lines to show the ack chain.
@Injectable()
export class MqttKafkaBridge
  implements OnApplicationBootstrap, OnApplicationShutdown
{
  private readonly log = new Logger(MqttKafkaBridge.name);
  private client?: MqttClient;
  private readonly producer: ReturnType<typeof createProducer>;
  readonly stats = { received: 0, forwarded: 0, failed: 0 };

  constructor(
    @Inject(bridgeConfig.KEY) private readonly config: BridgeConfig,
    @Inject(kafkaConfig.KEY) private readonly kafka: KafkaConfig,
  ) {
    if (kafka.brokers.length === 0)
      throw new Error('KAFKA_BROKERS must be set');
    this.producer = createProducer(kafka, `${kafka.clientId}-bridge`);
  }

  get connected() {
    return this.client?.connected ?? false;
  }

  onApplicationBootstrap() {
    const { mqttUrl, mqttClientId, mqttShareGroup } = this.config;
    const { mqttUsername, mqttPassword, mqttCaFile } = this.config;
    const topic = `$share/${mqttShareGroup}/${TELEGRAM_TOPIC}`;
    const client = connect(mqttUrl, {
      clientId: mqttClientId,
      username: mqttUsername,
      password: mqttPassword,
      ...(mqttCaFile && { ca: readFileSync(mqttCaFile) }),
      clean: false,
      reconnectPeriod: 2000,
    });
    this.client = client;
    const pending = new Map<number, Promise<void>>();
    holdAcks(client, pending);
    client.on('connect', (ack) => {
      this.log.log(
        `connected to ${redact(mqttUrl)} as ${mqttClientId}, ${topic} -> ${this.kafka.telegramsTopic}`,
      );
      if (!ack.sessionPresent) client.subscribe(topic, { qos: 1 });
    });
    client.on('error', (err) => this.log.error(err.message));
    client.on('message', (mqttTopic, payload, packet) => {
      this.stats.received++;
      const sent = this.forward(mqttTopic, payload);
      if (packet.messageId !== undefined) pending.set(packet.messageId, sent);
      sent.catch(() => {});
    });
  }

  private async forward(mqttTopic: string, payload: Buffer) {
    try {
      await this.producer.send({
        messages: [
          {
            topic: this.kafka.telegramsTopic,
            key: senderOf(payload),
            value: payload,
            headers: { gateway: mqttTopic.split('/')[1] ?? '' },
          },
        ],
      });
      this.stats.forwarded++;
    } catch (err) {
      this.stats.failed++;
      this.log.error(`send failed: ${errorDetail(err)}; reconnecting`);
      // No ack went out; a new connection makes the broker resend what's unacked.
      this.client?.stream.destroy();
      throw err;
    }
  }

  async onApplicationShutdown() {
    await this.client?.endAsync();
    await this.producer.close();
  }
}

// The EURID from a telegram's JSON, upper case; undefined when there is none.
export function senderOf(payload: Buffer): string | undefined {
  try {
    const t = JSON.parse(payload.toString()) as { senderId?: unknown };
    return typeof t?.senderId === 'string' && /^[0-9a-f]{8}$/i.test(t.senderId)
      ? t.senderId.toUpperCase()
      : undefined;
  } catch {
    return undefined;
  }
}

const redact = (url: string) => url.replace(/\/\/[^@/]*@/, '//***@');
