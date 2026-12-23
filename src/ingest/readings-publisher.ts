import {
  Inject,
  Injectable,
  Logger,
  OnApplicationShutdown,
} from '@nestjs/common';
import { createProducer } from '@/common/kafka.js';
import { codecFor, schemas, type Codec } from '@/common/schema-registry.js';
import { ingestConfig, type IngestConfig } from '@/config/ingest.config.js';
import { kafkaConfig, type KafkaConfig } from '@/config/kafka.config.js';
import { Reading } from '@/readings/reading.schema.js';
import { dedupeKey } from '@/readings/readings.writer.js';

// A decoded reading on sensorgrid.readings, keyed by device. What the Flink job reads
// (schemas/reading.avsc; JSON without a schema registry).
export interface ReadingEvent {
  id: string; // dedupe key: device + time slot + values (readings.writer.ts)
  tenantId: string;
  deviceId: string;
  eep: string;
  room: string | null; // the device's location
  ts: number; // epoch ms, the gateway's receive time: Flink's event time
  values: Record<string, number | boolean>;
  gatewayId?: string | null; // null when read back from Avro
  rssi?: number | null;
}

export function toEvent(
  r: Reading,
  room: string | undefined,
  slotMs: number,
): ReadingEvent {
  return {
    id: dedupeKey(r, slotMs),
    tenantId: r.meta.tenantId.toString(),
    deviceId: r.meta.deviceId,
    eep: r.meta.eep,
    room: room ?? null,
    ts: r.ts.getTime(),
    values: r.values,
    gatewayId: r.gatewayId,
    rssi: r.rssi,
  };
}

// Bytes of readings per produce request: half of Kafka's default 1 MB per record batch.
const CHUNK_BYTES = 512 * 1024;

// Splits messages into runs of at most `max` bytes of values (at least one each).
export function chunks<T extends { value: Buffer }>(
  messages: T[],
  max: number,
) {
  const out: T[][] = [];
  let current: T[] = [];
  let bytes = 0;
  for (const m of messages) {
    if (current.length > 0 && bytes + m.value.length > max) {
      out.push(current);
      current = [];
      bytes = 0;
    }
    current.push(m);
    bytes += m.value.length;
  }
  if (current.length > 0) out.push(current);
  return out;
}

// With INGEST_SOURCE=kafka, every batch the ingest stores is also published, before the
// batch counts as done. So the telegrams' offsets are committed only once their readings
// are in MongoDB and in Kafka; a failure in either redelivers the batch. Redelivered
// readings are published again (MongoDB drops its copies with INGEST_DEDUPE=key, but
// skipping them here would lose readings whose first publish failed): the topic is
// at least once and the Flink job drops repeats by `id`.
@Injectable()
export class ReadingsPublisher implements OnApplicationShutdown {
  private readonly log = new Logger(ReadingsPublisher.name);
  private readonly producer?: ReturnType<typeof createProducer>;
  private readonly codec: Codec<ReadingEvent>;

  constructor(
    @Inject(kafkaConfig.KEY) private readonly kafka: KafkaConfig,
    @Inject(ingestConfig.KEY) private readonly ingest: IngestConfig,
  ) {
    this.codec = codecFor(kafka, kafka.readingsTopic, schemas.reading);
    if (ingest.source === 'kafka' && kafka.readingsTopic) {
      this.producer = createProducer(kafka, `${kafka.clientId}-readings`);
      this.log.log(`publishing stored readings to ${kafka.readingsTopic}`);
    }
  }

  get enabled() {
    return this.producer !== undefined;
  }

  async publish(batch: Reading[], rooms: (string | undefined)[]) {
    if (!this.producer || batch.length === 0) return;
    // A refused schema or a registry that is down throws here: the batch isn't done,
    // and its telegrams come again.
    const values = await Promise.all(
      batch.map((r, i) =>
        this.codec.encode(toEvent(r, rooms[i], this.ingest.dedupeMs)),
      ),
    );
    const messages = batch.map((r, i) => ({
      topic: this.kafka.readingsTopic,
      key: r.meta.deviceId,
      value: values[i],
    }));
    // In chunks, one after another (so each device's readings stay in order). A batch
    // can come almost entirely from one telegrams partition, a few hundred devices; keyed
    // the same way, all of its readings then land on one readings partition, and Kafka
    // refuses a record batch over 1 MB (message.max.bytes). Found by the drain benchmark:
    // 4,490 readings from 152 devices, 1.1 MB, refused on every redelivery.
    for (const chunk of chunks(messages, CHUNK_BYTES))
      await this.producer.send({ messages: chunk });
  }

  async onApplicationShutdown() {
    await this.producer?.close();
  }
}
