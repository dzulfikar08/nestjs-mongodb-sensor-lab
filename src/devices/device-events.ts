import {
  Injectable,
  Logger,
  OnApplicationBootstrap,
  OnModuleDestroy,
} from '@nestjs/common';
import { EventEmitter2, OnEvent } from '@nestjs/event-emitter';
import { InjectConnection } from '@nestjs/mongoose';
import { type Connection, mongo, Types } from 'mongoose';
import { errorDetail } from '@/common/errors.js';

// Emitted after a device is commissioned, deleted or restored, so whoever caches
// devices by radio ID (TelegramProcessor) can drop that entry.
export const DEVICE_CHANGED = 'device.changed';
// Emitted when changes from other processes may have been missed: drop everything.
export const DEVICES_RESYNC = 'devices.resync';

export interface DeviceChanged {
  eurid: string;
  change: 'commissioned' | 'deleted' | 'restored';
  // Relayed from another process: not published again.
  remote?: boolean;
}

export const CHANGES = 'device_changes';
const CHANGES_BYTES = 1 << 20; // a few thousand changes; old ones are overwritten
const NAMESPACE_EXISTS = 48;
const RETRY_MS = 1000;
// Changes this much older than our start are not replayed. They are harmless (an
// eviction), this only keeps a restart from walking the whole collection's events.
const REPLAY_MS = 60_000;

type ChangeDoc = {
  eurid?: string;
  change: DeviceChanged['change'] | 'start';
  origin: string;
  at: Date;
};

// @nestjs/event-emitter only reaches listeners in this process, and on k8s the API
// pods (where devices change) and the ingest pods (where the cache is) are different
// processes. So each local change is also written to a small capped collection, and
// every process tails it and emits the other processes' changes locally. Tailable
// cursors work on a standalone mongod; change streams would need a replica set.
// If MongoDB is unreachable the change is lost and ingest falls back to the cache's
// 30 s expiry; when the tail reconnects, DEVICES_RESYNC empties the caches.
@Injectable()
export class DeviceEventsRelay
  implements OnApplicationBootstrap, OnModuleDestroy
{
  private readonly log = new Logger(DeviceEventsRelay.name);
  private readonly origin = new Types.ObjectId().toHexString();
  private cursor?: mongo.FindCursor<ChangeDoc>;
  private tail?: Promise<void>;
  private stopped = false;

  constructor(
    @InjectConnection() private readonly conn: Connection,
    private readonly events: EventEmitter2,
  ) {}

  private get changes() {
    return this.conn.db!.collection<ChangeDoc>(CHANGES);
  }

  async onApplicationBootstrap(): Promise<void> {
    try {
      await this.conn.db!.createCollection(CHANGES, {
        capped: true,
        size: CHANGES_BYTES,
      });
    } catch (err) {
      if ((err as { code?: number }).code !== NAMESPACE_EXISTS) throw err;
    }
    // A tailable cursor on an empty capped collection dies at once; this marker
    // makes sure there is a document to wait behind.
    const start = new Date();
    await this.changes.insertOne({
      change: 'start',
      origin: this.origin,
      at: start,
    });
    this.tail = this.follow(new Date(start.getTime() - REPLAY_MS));
  }

  async onModuleDestroy(): Promise<void> {
    this.stopped = true;
    await this.cursor?.close().catch(() => {});
    await this.tail;
  }

  @OnEvent(DEVICE_CHANGED)
  async publish(e: DeviceChanged): Promise<void> {
    if (e.remote) return;
    try {
      await this.changes.insertOne({
        eurid: e.eurid,
        change: e.change,
        origin: this.origin,
        at: new Date(),
      });
    } catch (err) {
      this.log.warn(
        `other processes see ${e.eurid} ${e.change} only when their cache expires: ${errorDetail(err)}`,
      );
    }
  }

  private async follow(since: Date): Promise<void> {
    for (let first = true; !this.stopped; first = false) {
      if (!first) {
        // The cursor died (MongoDB restarted, or the collection wrapped past it).
        this.events.emit(DEVICES_RESYNC);
        await new Promise((r) => setTimeout(r, RETRY_MS));
        if (this.stopped) return;
      }
      try {
        this.cursor = this.changes.find(
          { at: { $gte: since } },
          { tailable: true, awaitData: true },
        );
        for await (const doc of this.cursor) {
          if (doc.origin === this.origin || doc.change === 'start') continue;
          this.events.emit(DEVICE_CHANGED, {
            eurid: doc.eurid!,
            change: doc.change,
            remote: true,
          } satisfies DeviceChanged);
        }
      } catch (err) {
        if (!this.stopped)
          this.log.warn(`device changes tail lost: ${errorDetail(err)}`);
      }
      since = new Date(Date.now() - REPLAY_MS);
    }
  }
}
