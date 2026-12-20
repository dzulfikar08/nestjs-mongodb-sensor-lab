import {
  Inject,
  Injectable,
  Logger,
  OnApplicationBootstrap,
  OnApplicationShutdown,
} from '@nestjs/common';
import { connect, MqttClient, type Packet } from 'mqtt';
import { ingestConfig, type IngestConfig } from '../config/ingest.config.js';
import { TelegramProcessor } from './telegram-processor.js';

// Gateways publish each telegram to gateways/<gatewayId>/telegrams.
export const TELEGRAM_TOPIC = 'gateways/+/telegrams';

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
    if (ackAfterWrite) this.deferAcks(client, written);
    client.on('message', (topic, payload, packet) => {
      const gatewayId = topic.split('/')[1];
      const done = this.processor.handle(gatewayId, payload);
      if (ackAfterWrite && packet.messageId !== undefined)
        written.set(packet.messageId, done);
      else done.catch(() => {}); // the processor logs failed batches
    });
  }

  // mqtt.js acknowledges a QoS 1 message (PUBACK) as soon as it has been received, so a
  // crash loses every telegram still in the batch buffer. Holding the ack until the
  // telegram is in MongoDB means the broker keeps it and resends it after a crash.
  // mqtt.js has no option for that, so this wraps its packet writer. Two things follow:
  // - The broker only lets so many unacknowledged messages out per client
  //   (Mosquitto's max_inflight_messages), and a batch can never be bigger than that.
  // - A crash after the insert but before the acks resends telegrams that are already
  //   stored: duplicates.
  // AMQP has ack-after-write built in (ack each delivery by tag when it's stored), which
  // is one reason for the RabbitMQ path in amqp-consumer.ts.
  private deferAcks(client: MqttClient, written: Map<number, Promise<void>>) {
    const raw = client as unknown as {
      _sendPacket: (
        packet: Packet,
        cb?: () => void,
        ...rest: unknown[]
      ) => void;
    };
    const send = raw._sendPacket.bind(client);
    raw._sendPacket = (packet, cb, ...rest) => {
      const id = packet.cmd === 'puback' ? packet.messageId : undefined;
      const done = id === undefined ? undefined : written.get(id);
      if (!done) return send(packet, cb, ...rest);
      written.delete(id!);
      cb?.(); // let mqtt.js read the next message now
      done.then(
        () => send(packet),
        () => {}, // not stored: no ack, so the broker redelivers after a reconnect
      );
    };
  }

  async onApplicationShutdown() {
    await this.client?.endAsync();
  }
}
