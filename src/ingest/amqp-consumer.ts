import {
  Inject,
  Injectable,
  Logger,
  OnApplicationBootstrap,
  OnApplicationShutdown,
  OnModuleDestroy,
} from '@nestjs/common';
import {
  connect,
  type Channel,
  type ChannelModel,
  type ConsumeMessage,
  type RecoveringChannelModel,
} from 'amqplib';
import { ingestConfig, type IngestConfig } from '@/config/ingest.config.js';
import { TelegramProcessor } from './telegram-processor.js';

// INGEST_SOURCE=amqp: gateways still speak MQTT, to RabbitMQ's MQTT plugin, which routes
// gateways/<gw>/telegrams to amq.topic as gateways.<gw>.telegrams. A durable quorum queue
// bound to that (infra/rabbitmq/definitions.json) holds them until this consumer has
// stored them.
//
// Ack after write is native here: AMQP acks each delivery by tag whenever the consumer
// likes, so a telegram is acked only once its batch is in MongoDB. The MQTT path needs a
// hack for the same thing (wrapping mqtt.js's _sendPacket, see src/common/mqtt-acks.ts).
// A crash redelivers whatever wasn't acked; telegrams stored but not yet acked come back
// as duplicates (INGEST_DEDUPE=key drops them).
@Injectable()
export class AmqpConsumer
  implements OnApplicationBootstrap, OnModuleDestroy, OnApplicationShutdown
{
  private readonly log = new Logger(AmqpConsumer.name);
  private connection?: RecoveringChannelModel;
  private channel?: Channel;
  private consumerTag?: string;
  // Telegrams handed to the processor and not yet acked or nacked.
  private readonly inFlight = new Set<Promise<void>>();

  constructor(
    private readonly processor: TelegramProcessor,
    @Inject(ingestConfig.KEY) private readonly config: IngestConfig,
  ) {}

  async onApplicationBootstrap() {
    const { source, amqpUrl, amqpQueue: queue } = this.config;
    if (source !== 'amqp' || !amqpUrl) return;
    // With recovery, amqplib reconnects on its own and calls setup after every
    // (re)connect. waitForConnect: false so a broker that is down doesn't block startup.
    const connection = await connect(amqpUrl, {
      recovery: {
        waitForConnect: false,
        maxDelay: 5000,
        setup: (model: ChannelModel) => this.setup(model),
      },
    });
    this.connection = connection;
    // Required: without an error listener the process exits on a connection error even
    // though recovery would reconnect.
    connection.on('error', (err: Error) => this.log.error(err.message));
    connection.on('disconnect', (err: Error) =>
      this.log.warn(`disconnected: ${err.message}`),
    );
    connection.on('connect', () =>
      this.log.log(`connected to ${redact(amqpUrl)}, consuming ${queue}`),
    );
  }

  // Runs on every (re)connect. Messages unacked on a lost channel go back to the queue.
  async setup(model: ChannelModel) {
    const ch = await model.createChannel();
    ch.on('error', (err: Error) => this.log.error(`channel: ${err.message}`));
    // How many unacked telegrams RabbitMQ lets this consumer hold (see ingest.config.ts).
    await ch.prefetch(this.config.amqpPrefetch);
    const { consumerTag } = await ch.consume(
      this.config.amqpQueue,
      (msg) => this.onMessage(ch, msg),
      { noAck: false },
    );
    this.channel = ch;
    this.consumerTag = consumerTag;
  }

  private onMessage(ch: Channel, msg: ConsumeMessage | null) {
    if (!msg) {
      this.log.warn('consumer cancelled by the broker (queue deleted?)');
      return;
    }
    const settled = this.processor.handle(gatewayOf(msg), msg.content).then(
      () => settle(() => ch.ack(msg)),
      // The batch failed to insert: back to the queue. The quorum queue counts
      // deliveries: after x-delivery-limit (5) redeliveries it dead-letters the telegram.
      () => settle(() => ch.nack(msg, false, true)),
    );
    this.inFlight.add(settled);
    void settled.finally(() => this.inFlight.delete(settled));
  }

  // On shutdown, before the channel closes: stop new deliveries, store what was
  // delivered and ack it, so the last batch isn't redelivered as duplicates.
  async onModuleDestroy() {
    const ch = this.channel;
    if (!ch || !this.consumerTag) return;
    await settleAsync(() => ch.cancel(this.consumerTag!));
    // Let telegrams still being decoded reach the batch, then write it.
    await new Promise((r) => setImmediate(r));
    await this.processor.flush();
    // Stragglers (a device lookup that was still running) go out with the processor's
    // next flush, at most INGEST_FLUSH_MS later.
    await Promise.allSettled(this.inFlight);
    // One round trip after the acks. Without it a quorum queue can return telegrams
    // whose acks were sent just before the close, and the next consumer stores them
    // again (measured here: 67 of 100 redelivered after ack and an immediate close).
    await settleAsync(() => ch.checkQueue(this.config.amqpQueue));
  }

  async onApplicationShutdown() {
    await settleAsync(() => this.channel?.close());
    await settleAsync(() => this.connection?.close());
  }
}

// Routing key gateways.<gw>.telegrams: the MQTT topic with / turned into . A telegram
// moved back from the dead-letter queue straight into the queue ("Move messages" in the
// UI) has the queue's name as its routing key; its x-death header keeps the original.
const GATEWAY_KEY = /^gateways\.([^.]+)\.telegrams$/;

export function gatewayOf(msg: ConsumeMessage): string {
  const deaths = msg.properties.headers?.['x-death'] as
    { 'routing-keys'?: string[] }[] | undefined;
  for (const key of [
    msg.fields.routingKey,
    ...(deaths?.[0]?.['routing-keys'] ?? []),
  ]) {
    const gw = GATEWAY_KEY.exec(key)?.[1];
    if (gw) return gw;
  }
  return 'unknown';
}

// Ack or nack on a channel that has closed throws. Nothing is lost: RabbitMQ requeues
// every message a closed channel left unacked.
function settle(fn: () => void) {
  try {
    fn();
  } catch {
    // channel gone
  }
}

async function settleAsync(fn: () => Promise<unknown> | undefined) {
  try {
    await fn();
  } catch {
    // already closed
  }
}

const redact = (url: string) => url.replace(/\/\/[^@/]*@/, '//***@');
