import {
  ConflictException,
  Injectable,
  NotFoundException,
} from '@nestjs/common';
import { InjectModel } from '@nestjs/mongoose';
import { Model, mongo, Types } from 'mongoose';
import { Device } from './device.schema.js';
import { CommissionDeviceDto } from './dto.js';

const DUPLICATE_KEY = 11000;

export interface LastSeen {
  eurid: string;
  at: Date;
  values: Record<string, number | boolean>;
  rssi?: number;
}

@Injectable()
export class DevicesService {
  constructor(
    @InjectModel(Device.name) private readonly devices: Model<Device>,
  ) {}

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

  list(tenantId: string): Promise<Device[]> {
    return this.devices
      .find({ tenantId: new Types.ObjectId(tenantId) })
      .sort({ name: 1 })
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

  async remove(tenantId: string, eurid: string): Promise<void> {
    const res = await this.devices.deleteOne(this.owned(tenantId, eurid));
    if (res.deletedCount === 0)
      throw new NotFoundException(`device ${eurid} not found`);
  }

  // Used by ingest: no tenant filter, because the radio ID is what identifies the device.
  findForIngest(eurid: string) {
    return this.devices.findOne({ eurid }, { tenantId: 1, eep: 1 }).lean();
  }

  async recordLastSeen(updates: LastSeen[]): Promise<void> {
    if (updates.length === 0) return;
    await this.devices.bulkWrite(
      updates.map((u) => ({
        updateOne: {
          filter: { eurid: u.eurid },
          update: {
            $set: { lastSeenAt: u.at, lastValues: u.values, lastRssi: u.rssi },
          },
        },
      })),
      { ordered: false },
    );
  }

  private owned(tenantId: string, eurid: string) {
    return {
      tenantId: new Types.ObjectId(tenantId),
      eurid: eurid.toUpperCase(),
    };
  }
}
