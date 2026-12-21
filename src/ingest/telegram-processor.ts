import { Inject, Injectable, Logger, OnModuleDestroy } from '@nestjs/common';
import { Types } from 'mongoose';
import { ingestConfig, type IngestConfig } from '@/config/ingest.config.js';
import { DevicesService } from '@/devices/devices.service.js';
import { errorDetail } from '@/common/errors.js';
import { decodeTelegram } from '@/profiles/eep.js';
import { Reading } from '@/readings/reading.schema.js';
import { ReadingsWriter } from '@/readings/readings.writer.js';
import { ReadingsPublisher } from './readings-publisher.js';
import { parseTelegram } from './telegram.js';

type DeviceRef = {
  tenantId: Types.ObjectId;
  eep: string;
  location?: string;
} | null;

// Device lookups are cached so ingest doesn't query MongoDB per telegram.
// Trade-off: a deleted device keeps being accepted for up to this long.
const CACHE_MS = 30_000;

// One promise per batch: settles when the batch is in MongoDB (or failed to get there).
function batchPromise() {
  let resolve!: () => void;
  let reject!: (err: Error) => void;
  const promise = new Promise<void>(
    (res, rej) => ((resolve = res), (reject = rej)),
  );
  promise.catch(() => {}); // nobody may be waiting on it
  return { promise, resolve, reject };
}

// Decodes telegrams and writes them in batches. Batching matters: one insert per
// telegram does not survive thousands of sensors; one insertMany per second does.
@Injectable()
export class TelegramProcessor implements OnModuleDestroy {
  private readonly log = new Logger(TelegramProcessor.name);
  private buffer: Reading[] = [];
  // Each buffered reading's room (its device's location), for the readings topic.
  private rooms: (string | undefined)[] = [];
  private batchDone = batchPromise();
  private timer?: NodeJS.Timeout;
  private flushing: Promise<void> = Promise.resolve();
  private readonly cache = new Map<
    string,
    { ref: Promise<DeviceRef>; until: number }
  >();
  // Dedupe "memory": each device's last payload and when it arrived.
  private readonly lastPayload = new Map<
    string,
    { data: string; at: number }
  >();

  readonly stats = {
    received: 0,
    stored: 0,
    teachIn: 0,
    unknownDevice: 0,
    invalid: 0,
    duplicate: 0,
    flushes: 0,
    firstReceivedAt: 0, // epoch ms, for measuring drains
    lastFlushAt: 0,
  };

  constructor(
    private readonly devices: DevicesService,
    private readonly writer: ReadingsWriter,
    private readonly publisher: ReadingsPublisher,
    @Inject(ingestConfig.KEY) private readonly config: IngestConfig,
  ) {}

  // Resolves once the telegram needs nothing more: its reading is stored, or it was
  // dropped on purpose (invalid, teach-in, unknown device, duplicate). Rejects if its
  // batch failed to insert. The MQTT listener can hold the broker's ack until then.
  async handle(gatewayId: string, raw: Buffer | string): Promise<void> {
    this.stats.received++;
    this.stats.firstReceivedAt ||= Date.now();
    const t = parseTelegram(raw);
    if (!t) {
      this.stats.invalid++;
      return;
    }
    const eurid = t.senderId.toUpperCase();
    const device = await this.lookup(eurid);
    if (!device) {
      // A real platform would list these as "discovered devices" for commissioning.
      this.stats.unknownDevice++;
      return;
    }
    const decoded = decodeTelegram(device.eep, t.rorg, t.data);
    if (decoded.kind === 'teach-in') {
      this.stats.teachIn++;
      return;
    }
    if (decoded.kind === 'error') {
      this.stats.invalid++;
      this.log.debug(`${eurid}: ${decoded.reason}`);
      return;
    }
    const ts = t.receivedAt ? new Date(t.receivedAt) : new Date();
    if (Number.isNaN(ts.getTime())) {
      this.stats.invalid++;
      return;
    }
    if (this.isRepeat(eurid, t.data, ts)) {
      this.stats.duplicate++;
      return;
    }
    this.buffer.push({
      ts,
      meta: { tenantId: device.tenantId, deviceId: eurid, eep: device.eep },
      values: decoded.values,
      rssi: t.rssi,
      gatewayId,
    });
    this.rooms.push(device.location);
    const done = this.batchDone.promise;
    if (this.buffer.length >= this.config.batchSize) void this.flush();
    else
      this.timer ??= setTimeout(() => void this.flush(), this.config.flushMs);
    return done;
  }

  // Flushes run one after another, so two batches never race.
  flush(): Promise<void> {
    this.flushing = this.flushing.then(() => this.flushNow());
    return this.flushing;
  }

  async onModuleDestroy() {
    await this.flush();
  }

  // Dedupe "memory": the same payload from the same device within the window is another
  // gateway's copy of one radio telegram. Sees only this instance's telegrams.
  private isRepeat(eurid: string, data: string, ts: Date): boolean {
    if (this.config.dedupe !== 'memory') return false;
    const prev = this.lastPayload.get(eurid);
    if (
      prev &&
      prev.data === data &&
      Math.abs(prev.at - ts.getTime()) < this.config.dedupeMs
    )
      return true;
    this.lastPayload.set(eurid, { data, at: ts.getTime() });
    return false;
  }

  private async flushNow() {
    clearTimeout(this.timer);
    this.timer = undefined;
    const batch = this.buffer;
    const rooms = this.rooms;
    const done = this.batchDone;
    this.buffer = [];
    this.rooms = [];
    this.batchDone = batchPromise();
    if (batch.length === 0) return done.resolve();
    try {
      const stored = await this.writer.insertBatch(batch);
      const duplicates = batch.length - stored.length;
      if (this.config.updateLastSeen)
        await this.devices.recordLastSeen(newestPerDevice(batch));
      // INGEST_SOURCE=kafka: to sensorgrid.readings too, before the batch is done
      // (readings-publisher.ts explains why the whole batch).
      await this.publisher.publish(batch, rooms);
      this.stats.stored += batch.length - duplicates;
      this.stats.duplicate += duplicates;
      this.stats.flushes++;
      this.stats.lastFlushAt = Date.now();
      done.resolve();
    } catch (err) {
      // Acking on receipt (the default), a failed batch is lost. Acking after the write,
      // its telegrams stay unacknowledged and the broker resends them after a reconnect.
      this.log.error(`failed batch of ${batch.length}: ${errorDetail(err)}`);
      done.reject(err as Error);
    }
  }

  // Caches the promise, not the result: when a flood of telegrams from a device arrives
  // before its first lookup returns, they all wait on that one query instead of each
  // sending its own.
  private lookup(eurid: string): Promise<DeviceRef> {
    const hit = this.cache.get(eurid);
    if (hit && hit.until > Date.now()) return hit.ref;
    const ref = this.devices
      .findForIngest(eurid)
      .then((doc): DeviceRef =>
        doc
          ? { tenantId: doc.tenantId, eep: doc.eep, location: doc.location }
          : null,
      );
    this.cache.set(eurid, { ref, until: Date.now() + CACHE_MS });
    ref.catch(() => this.cache.delete(eurid)); // retry next time
    return ref;
  }
}

// Each device's newest reading in a batch, for its "last seen" state.
function newestPerDevice(batch: Reading[]) {
  const latest = new Map<string, Reading>();
  for (const r of batch) {
    const prev = latest.get(r.meta.deviceId);
    if (!prev || prev.ts <= r.ts) latest.set(r.meta.deviceId, r);
  }
  return [...latest.values()].map((r) => ({
    eurid: r.meta.deviceId,
    at: r.ts,
    values: r.values,
    rssi: r.rssi,
  }));
}
