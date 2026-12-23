import { Injectable } from '@nestjs/common';
import { InjectModel } from '@nestjs/mongoose';
import { Model } from 'mongoose';
import { Device } from './device.schema.js';
import { DiscoveredDevice } from './discovered-device.schema.js';

// What the ingest saw of one unknown radio since its last write.
export interface Sighting {
  eurid: string;
  rorg: string;
  firstSeenAt: Date;
  lastSeenAt: Date;
  count: number;
  gatewayId: string;
  rssi?: number;
}

@Injectable()
export class DiscoveredDevicesService {
  constructor(
    @InjectModel(DiscoveredDevice.name)
    private readonly discovered: Model<DiscoveredDevice>,
    @InjectModel(Device.name) private readonly devices: Model<Device>,
  ) {}

  // One upsert per radio. $min and $max rather than $setOnInsert for the first sighting:
  // several ingest pods write their own counts, in no particular order, and $min keeps
  // the earliest whichever arrives first. The gateway and RSSI are the last write's.
  async record(sightings: Sighting[]): Promise<void> {
    if (sightings.length === 0) return;
    await this.discovered.bulkWrite(
      sightings.map((s) => ({
        updateOne: {
          filter: { _id: s.eurid },
          update: {
            $min: { firstSeenAt: s.firstSeenAt },
            $max: { lastSeenAt: s.lastSeenAt },
            $inc: { count: s.count },
            $set: { rorg: s.rorg, gatewayId: s.gatewayId, rssi: s.rssi },
          },
          upsert: true,
        },
      })),
      { ordered: false },
    );
  }

  // Most recently heard first, without the radios commissioned since: the ingest keeps
  // a device lookup for 30 s, so a just-commissioned radio is still recorded here for
  // that long. Filtering at read time also covers a device deleted and then heard
  // again: it shows up here, as it should.
  list(page: { limit: number; offset: number }) {
    return this.discovered.aggregate<DiscoveredDevice>([
      { $sort: { lastSeenAt: -1, _id: 1 } },
      {
        $lookup: {
          from: this.devices.collection.name,
          localField: '_id',
          foreignField: 'eurid',
          // Uses the partial unique index on live devices (eurid_live).
          pipeline: [{ $match: { deletedAt: null } }, { $project: { _id: 1 } }],
          as: 'live',
        },
      },
      { $match: { live: { $size: 0 } } },
      { $skip: page.offset },
      { $limit: page.limit },
      { $project: { live: 0 } },
    ]);
  }
}
