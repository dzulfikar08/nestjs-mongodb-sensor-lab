import {
  ConflictException,
  Injectable,
  Logger,
  NotFoundException,
  OnModuleInit,
} from '@nestjs/common';
import { EventEmitter2 } from '@nestjs/event-emitter';
import { InjectModel } from '@nestjs/mongoose';
import { Model, mongo, Types } from 'mongoose';
import { DEVICE_CHANGED, type DeviceChanged } from './device-events.js';
import { Device, OLD_INDEXES } from './device.schema.js';
import { CommissionDeviceDto } from './dto.js';

const DUPLICATE_KEY = 11000;
const INDEX_NOT_FOUND = 27;
const NAMESPACE_NOT_FOUND = 26;
const LIVE = { deletedAt: null };
type Page = { limit: number; offset: number };

export interface LastSeen {
  eurid: string;
  at: Date;
  values: Record<string, number | boolean>;
  rssi?: number;
}

// The live device, if it has no last-seen time yet or an older one than this reading's.
export function lastSeenFilter(u: LastSeen) {
  return {
    eurid: u.eurid,
    ...LIVE,
    $or: [{ lastSeenAt: null }, { lastSeenAt: { $lt: u.at } }],
  };
}

@Injectable()
export class DevicesService implements OnModuleInit {
  private readonly log = new Logger(DevicesService.name);

  constructor(
    @InjectModel(Device.name) private readonly devices: Model<Device>,
    private readonly events: EventEmitter2,
  ) {}

  // Mongoose builds new indexes but never drops old ones, so drop what earlier versions
  // built (see OLD_INDEXES). Safe with several replicas starting at once: whoever loses
  // the race gets "index not found".
  async onModuleInit(): Promise<void> {
    for (const name of OLD_INDEXES) {
      try {
        await this.devices.collection.dropIndex(name);
        this.log.log(`dropped the old ${name} index`);
      } catch (err) {
        const code = (err as { code?: number }).code;
        if (code !== INDEX_NOT_FOUND && code !== NAMESPACE_NOT_FOUND) throw err;
      }
    }
  }

  // Insert and map the unique-index violation to 409. Checking first would let two
  // concurrent requests both pass the check.
  async commission(
    tenantId: string,
    dto: CommissionDeviceDto,
  ): Promise<Device> {
    try {
      const device = await this.devices.create({
        tenantId: new Types.ObjectId(tenantId),
        eurid: dto.eurid,
        eep: dto.eep,
        name: dto.name,
        location: dto.location,
      });
      await this.changed(device.eurid, 'commissioned');
      return device.toObject();
    } catch (err) {
      if (err instanceof mongo.MongoServerError && err.code === DUPLICATE_KEY) {
        throw new ConflictException(
          `device ${dto.eurid} is already commissioned`,
        );
      }
      throw err;
    }
  }

  // Sorted by name, then radio ID, so pages don't overlap when two devices share a name.
  list(tenantId: string, page: Page): Promise<Device[]> {
    return this.devices
      .find({ tenantId: new Types.ObjectId(tenantId), ...LIVE })
      .sort({ name: 1, eurid: 1 })
      .skip(page.offset)
      .limit(page.limit)
      .lean();
  }

  // The tenant's deleted devices, newest first, so a delete can be undone.
  listDeleted(tenantId: string, page: Page): Promise<Device[]> {
    return this.devices
      .find({
        tenantId: new Types.ObjectId(tenantId),
        deletedAt: { $ne: null },
      })
      .sort({ deletedAt: -1, _id: -1 })
      .skip(page.offset)
      .limit(page.limit)
      .lean();
  }

  // Always filter by tenant as well as eurid: another tenant's device must look like "not found".
  async get(tenantId: string, eurid: string): Promise<Device> {
    const device = await this.devices
      .findOne(this.owned(tenantId, eurid))
      .lean();
    if (!device) throw new NotFoundException(`device ${eurid} not found`);
    return device;
  }

  // Soft delete. Ingest stops accepting the device as soon as the change reaches it
  // (device-events.ts); its readings stay until their TTL.
  async remove(tenantId: string, eurid: string): Promise<void> {
    const res = await this.devices.updateOne(this.owned(tenantId, eurid), {
      $set: { deletedAt: new Date() },
    });
    if (res.matchedCount === 0)
      throw new NotFoundException(`device ${eurid} not found`);
    await this.changed(eurid, 'deleted');
  }

  // Undoes the most recent delete of this EURID. 409 if the radio ID has been
  // commissioned again since: the partial unique index refuses a second live copy.
  async restore(tenantId: string, eurid: string): Promise<Device> {
    try {
      const device = await this.devices
        .findOneAndUpdate(
          {
            tenantId: new Types.ObjectId(tenantId),
            eurid: eurid.toUpperCase(),
            deletedAt: { $ne: null },
          },
          { $set: { deletedAt: null } },
          { sort: { deletedAt: -1 }, returnDocument: 'after' },
        )
        .lean();
      if (!device)
        throw new NotFoundException(`no deleted device ${eurid} to restore`);
      await this.changed(device.eurid, 'restored');
      return device;
    } catch (err) {
      if (err instanceof mongo.MongoServerError && err.code === DUPLICATE_KEY) {
        throw new ConflictException(
          `device ${eurid} has been commissioned again since it was deleted`,
        );
      }
      throw err;
    }
  }

  // Used by ingest: no tenant filter, because the radio ID is what identifies the device.
  findForIngest(eurid: string) {
    return this.devices
      .findOne({ eurid, ...LIVE }, { tenantId: 1, eep: 1, location: 1 })
      .lean();
  }

  async recordLastSeen(updates: LastSeen[]): Promise<void> {
    if (updates.length === 0) return;
    await this.devices.bulkWrite(
      updates.map((u) => ({
        updateOne: {
          // Live only: a deleted copy of the same radio ID must not get the update.
          // And only forward in time: ingest pods write batches in parallel, so a pod
          // can finish an older batch after another pod stored a newer one. Without the
          // condition, "last seen" went backwards (found by the shake game, whose page
          // showed a phone's stored readings counting down).
          filter: lastSeenFilter(u),
          update: {
            $set: { lastSeenAt: u.at, lastValues: u.values, lastRssi: u.rssi },
          },
        },
      })),
      { ordered: false },
    );
  }

  // Awaited, so when the request returns the change is published to other processes.
  private async changed(eurid: string, change: DeviceChanged['change']) {
    await this.events.emitAsync(DEVICE_CHANGED, {
      eurid: eurid.toUpperCase(),
      change,
    } satisfies DeviceChanged);
  }

  // Every lookup by the API: this tenant's live device. Deleted ones are "not found".
  private owned(tenantId: string, eurid: string) {
    return {
      tenantId: new Types.ObjectId(tenantId),
      eurid: eurid.toUpperCase(),
      ...LIVE,
    };
  }
}
