import {
  Inject,
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common';
import { InjectModel } from '@nestjs/mongoose';
import { Model, mongo, Types } from 'mongoose';
import { ingestConfig, type IngestConfig } from '@/config/ingest.config.js';
import { Reading } from './reading.schema.js';

const DUPLICATE_KEY = 11000;
// Landing mode: a plain collection the ingest writes to; the compactor moves it on.
const LANDING = 'readings_landing';
const COMPACT_FETCH = 50_000;
const COMPACT_CHUNK = 1_000;
// Dedupe "key" mode: claimed keys, dropped by a TTL index after an hour.
const SEEN = 'readings_seen';
const SEEN_TTL_S = 3600;

// Device + time slot + values: two gateways' copies of one telegram share it, unless
// a slot boundary falls between them.
export const dedupeKey = (r: Reading, slotMs: number) =>
  `${r.meta.deviceId}|${Math.floor(r.ts.getTime() / slotMs)}|${JSON.stringify(r.values)}`;

const byDeviceThenTime = (a: Reading, b: Reading) =>
  a.meta.deviceId < b.meta.deviceId
    ? -1
    : a.meta.deviceId > b.meta.deviceId
      ? 1
      : a.ts.getTime() - b.ts.getTime();

// Writes from the ingest. The settings and why each exists: src/config/ingest.config.ts
// and bench/README.md.
@Injectable()
export class ReadingsWriter implements OnModuleInit, OnModuleDestroy {
  private readonly log = new Logger(ReadingsWriter.name);
  private compactTimer?: NodeJS.Timeout;
  private compacting?: Promise<{ moved: number }>;

  constructor(
    @InjectModel(Reading.name) private readonly readings: Model<Reading>,
    @Inject(ingestConfig.KEY) private readonly config: IngestConfig,
  ) {}

  get mode() {
    return this.config.mode;
  }

  async onModuleInit() {
    if (this.config.dedupe === 'key') {
      await this.readings.db
        .collection(SEEN)
        .createIndex({ at: 1 }, { expireAfterSeconds: SEEN_TTL_S });
    }
    if (this.config.mode === 'landing' && this.config.compactMs > 0) {
      // Runs on every instance: a real deployment needs a lock so only one compacts.
      this.compactTimer = setInterval(
        () =>
          void this.compact().catch((err: Error) =>
            this.log.error(`compaction failed: ${err.message}`),
          ),
        this.config.compactMs,
      );
    }
  }

  onModuleDestroy() {
    clearInterval(this.compactTimer);
  }

  // Unordered insert: one bad document doesn't stop the rest of the batch.
  // Returns the readings it stored: all of them, less the duplicates dedupe "key" drops.
  async insertBatch(docs: Reading[]): Promise<Reading[]> {
    if (this.config.dedupe === 'key') docs = await this.claimKeys(docs);
    const stored = docs;
    if (docs.length > 0) {
      if (this.config.mode === 'landing') {
        await this.readings.db
          .collection(LANDING)
          .insertMany(docs, { ordered: false });
      } else {
        // Readings of one device next to each other: MongoDB then commits them into
        // the device's bucket together instead of one bucket write per reading.
        if (this.config.sortBatches) docs = [...docs].sort(byDeviceThenTime);
        // Through the model, not the raw collection: the model waits until it has
        // created the time-series collection, so an early insert can't make MongoDB
        // create a plain "readings" collection instead.
        await this.readings.insertMany(docs, { ordered: false, lean: true });
      }
    }
    return stored;
  }

  // The dedupe "key" mode's key for a reading. Readings published to Kafka carry it,
  // so the Flink job drops the same copies MongoDB does.
  dedupeKey(r: Reading): string {
    return dedupeKey(r, this.config.dedupeMs);
  }

  // Each reading claims a key with a unique _id in a plain collection, because the
  // time series can't have a unique index. The key is device + time slot + values, so
  // two gateways' copies of one telegram share it, unless a slot boundary falls
  // between them. Not atomic with the insert that follows (time-series collections
  // can't be written in a transaction): a crash between the two loses those readings
  // on redelivery, since their keys are already taken.
  private async claimKeys(docs: Reading[]): Promise<Reading[]> {
    if (docs.length === 0) return docs;
    const at = new Date();
    const keys = docs.map((r) => ({ _id: this.dedupeKey(r), at }));
    const taken = new Set<number>();
    try {
      await this.readings.db
        .collection<{ _id: string; at: Date }>(SEEN)
        .insertMany(keys, { ordered: false });
    } catch (err) {
      if (!(err instanceof mongo.MongoBulkWriteError)) throw err;
      for (const e of [err.writeErrors].flat()) {
        if (e.code !== DUPLICATE_KEY) throw err;
        taken.add(e.index);
      }
    }
    return docs.filter((_, i) => !taken.has(i));
  }

  // Landing mode: moves everything in the landing collection into the time series,
  // device by device. If it dies between the insert and the delete, those readings are
  // copied twice: the time series has no unique index to stop that.
  compact(): Promise<{ moved: number }> {
    this.compacting ??= this.compactNow().finally(
      () => (this.compacting = undefined),
    );
    return this.compacting;
  }

  private async compactNow() {
    const landing = this.readings.db.collection<
      Reading & { _id: Types.ObjectId }
    >(LANDING);
    let moved = 0;
    for (;;) {
      const docs = await landing
        .find({})
        .sort({ _id: 1 })
        .limit(COMPACT_FETCH)
        .toArray();
      if (docs.length === 0) break;
      const rows = docs
        .map(({ _id, ...r }): Reading => r)
        .sort(byDeviceThenTime);
      for (let i = 0; i < rows.length; i += COMPACT_CHUNK) {
        await this.readings.insertMany(rows.slice(i, i + COMPACT_CHUNK), {
          ordered: false,
          lean: true,
        });
      }
      await landing.deleteMany({ _id: { $in: docs.map((d) => d._id) } });
      moved += docs.length;
    }
    return { moved };
  }
}
