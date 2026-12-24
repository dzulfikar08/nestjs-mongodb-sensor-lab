import { Inject, Injectable, Logger, OnModuleDestroy } from '@nestjs/common';
import { OnEvent } from '@nestjs/event-emitter';
import { Types } from 'mongoose';
import { ingestConfig, type IngestConfig } from '@/config/ingest.config.js';
import {
  DEVICE_CHANGED,
  DEVICES_RESYNC,
  type DeviceChanged,
} from '@/devices/device-events.js';
import { DevicesService } from '@/devices/devices.service.js';
import {
  DiscoveredDevicesService,
  type Sighting,
} from '@/devices/discovered-devices.service.js';
import { errorDetail } from '@/common/errors.js';
import { decodeTelegram } from '@/profiles/eep.js';
import { Reading } from '@/readings/reading.schema.js';
import { ReadingsWriter } from '@/readings/readings.writer.js';
import { WebhooksService } from '@/webhooks/webhooks.service.js';
import { ReadingsPublisher } from './readings-publisher.js';
import { parseTelegram } from './telegram.js';

type DeviceRef = {
  tenantId: Types.ObjectId;
  eep: string;
  location?: string;
} | null;

// Device lookups are cached so ingest doesn't query MongoDB per telegram. A change
// to a device evicts its entry (device.changed); the expiry is the backstop for a
// change that never arrives (src/devices/device-events.ts).
const CACHE_MS = 30_000;
const EURID = /^[0-9A-F]{8}$/;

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
  // Each buffered reading's entry in the dedupe window (memory mode), so a failed
  // batch can take its entries back out.
  private windowEntries: (
    { eurid: string; data: string; at: number } | undefined
  )[] = [];
  private batchDone = batchPromise();
  private timer?: NodeJS.Timeout;
  // Readings in the batch being written now.
  private writing = 0;
  // Called after each batch, stored or failed (the MQTT listener reads again then).
  onBatchDone?: () => void;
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
  // Unknown radios heard since the last write, by EURID (INGEST_DISCOVERED).
  private sightings = new Map<string, Sighting>();
  private sightingsTimer?: NodeJS.Timeout;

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
    // MQTT listener: how often, and for how long in all, it stopped reading because
    // INGEST_MAX_PENDING telegrams were waiting.
    readPauses: 0,
    readPausedMs: 0,
  };

  constructor(
    private readonly devices: DevicesService,
    private readonly writer: ReadingsWriter,
    private readonly publisher: ReadingsPublisher,
    private readonly discovered: DiscoveredDevicesService,
    private readonly webhooks: WebhooksService,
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
      this.stats.unknownDevice++;
      this.sighted(eurid, t.rorg, gatewayId, t.rssi, t.receivedAt);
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
    const entry = this.isRepeat(eurid, t.data, ts);
    if (entry === 'repeat') {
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
    this.windowEntries.push(entry);
    const done = this.batchDone.promise;
    if (this.buffer.length >= this.config.batchSize) void this.flush();
    else
      this.timer ??= setTimeout(() => void this.flush(), this.config.flushMs);
    return done;
  }

  // Readings buffered or being written: what INGEST_MAX_PENDING bounds. Telegrams still
  // waiting for their device lookup are not counted; there are few, and they wait on one
  // query per device.
  get waiting(): number {
    return this.buffer.length + this.writing;
  }

  // Flushes run one after another, so two batches never race.
  flush(): Promise<void> {
    this.flushing = this.flushing.then(() => this.flushNow());
    return this.flushing;
  }

  async onModuleDestroy() {
    await Promise.all([this.flush(), this.writeSightings()]);
  }

  // Dedupe "memory": the same payload from the same device within the window is another
  // gateway's copy of one radio telegram. Sees only this instance's telegrams. Returns
  // 'repeat', or the window entry the telegram made (undefined with dedupe off).
  private isRepeat(eurid: string, data: string, ts: Date) {
    if (this.config.dedupe !== 'memory') return undefined;
    const prev = this.lastPayload.get(eurid);
    if (
      prev &&
      prev.data === data &&
      Math.abs(prev.at - ts.getTime()) < this.config.dedupeMs
    )
      return 'repeat';
    const entry = { eurid, data, at: ts.getTime() };
    this.lastPayload.set(eurid, { data, at: entry.at });
    return entry;
  }

  // A failed batch is redelivered (acking after the write, and on Kafka). Without this,
  // the window would still hold its telegrams and drop the redelivered copies as
  // repeats: they would be acknowledged and never stored.
  private forget(entries: typeof this.windowEntries) {
    for (const e of entries) {
      if (!e) continue;
      const cur = this.lastPayload.get(e.eurid);
      if (cur?.data === e.data && cur.at === e.at)
        this.lastPayload.delete(e.eurid);
    }
  }

  // An unknown radio: counted per EURID and written once per INGEST_FLUSH_MS, so a
  // neighbour's chatty sensor costs one upsert a second, not one per telegram. Not
  // tied to the telegram's ack: these are hints for commissioning, and a crash loses
  // at most a second of counts.
  private sighted(
    eurid: string,
    rorg: string,
    gatewayId: string,
    rssi: number | undefined,
    receivedAt: string | undefined,
  ) {
    if (!this.config.discovered || !EURID.test(eurid)) return;
    let at = receivedAt ? new Date(receivedAt) : new Date();
    if (Number.isNaN(at.getTime())) at = new Date();
    const s = this.sightings.get(eurid);
    if (!s) {
      this.sightings.set(eurid, {
        eurid,
        rorg,
        firstSeenAt: at,
        lastSeenAt: at,
        count: 1,
        gatewayId,
        rssi,
      });
    } else {
      s.count++;
      if (at < s.firstSeenAt) s.firstSeenAt = at;
      if (at >= s.lastSeenAt) {
        Object.assign(s, { lastSeenAt: at, rorg, gatewayId, rssi });
      }
    }
    this.sightingsTimer ??= setTimeout(
      () => void this.writeSightings(),
      this.config.flushMs,
    );
  }

  private async writeSightings() {
    clearTimeout(this.sightingsTimer);
    this.sightingsTimer = undefined;
    const batch = [...this.sightings.values()];
    this.sightings = new Map();
    try {
      await this.discovered.record(batch);
    } catch (err) {
      this.log.warn(
        `lost ${batch.length} discovered-device sightings: ${errorDetail(err)}`,
      );
    }
  }

  private async flushNow() {
    clearTimeout(this.timer);
    this.timer = undefined;
    const batch = this.buffer;
    const rooms = this.rooms;
    const entries = this.windowEntries;
    const done = this.batchDone;
    this.buffer = [];
    this.rooms = [];
    this.windowEntries = [];
    this.batchDone = batchPromise();
    if (batch.length === 0) return done.resolve();
    this.writing = batch.length;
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
      this.forget(entries);
      done.reject(err as Error);
      return;
    } finally {
      this.writing = 0;
      this.onBatchDone?.();
    }
    // After the batch is done, so a failed check never fails (or redelivers) a stored
    // batch; a crossing in it is then not sent. In the flush chain, so this pod checks
    // its batches in order. No rules, no work.
    try {
      await this.webhooks.evaluate(batch);
    } catch (err) {
      this.log.warn(
        `webhook check of ${batch.length} readings failed: ${errorDetail(err)}`,
      );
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
    ref.catch(() => {
      // Retry next time, unless an eviction already replaced the entry.
      if (this.cache.get(eurid)?.ref === ref) this.cache.delete(eurid);
    });
    return ref;
  }

  // A lookup in flight when the device changed may have read the old state; dropping
  // its entry means the next telegram asks again instead of reusing it.
  @OnEvent(DEVICE_CHANGED)
  evict(e: DeviceChanged): void {
    this.cache.delete(e.eurid);
  }

  @OnEvent(DEVICES_RESYNC)
  evictAll(): void {
    this.cache.clear();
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
