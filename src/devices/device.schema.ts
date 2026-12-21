import { Prop, Schema, SchemaFactory } from '@nestjs/mongoose';
import { HydratedDocument, Types } from 'mongoose';
import { PROFILES } from '@/profiles/eep.js';

export type DeviceDocument = HydratedDocument<Device>;

export const LIVE_EURID_INDEX = 'eurid_live';
// Indexes earlier versions built, which DevicesService drops at startup:
// eurid_1, unique over every row (before soft delete), would block re-commissioning;
// tenantId_1_name_1 is a prefix of the list's index (with eurid, for stable pages).
export const OLD_INDEXES = ['eurid_1', 'tenantId_1_name_1'];

// A commissioned sensor. The EURID is the 32-bit radio ID printed on the device
// (8 hex digits); a radio ID can belong to only one tenant at a time.
// Deleting is soft (deletedAt set): the row stays for history and undo, and the
// radio ID is free to be commissioned again, by the same tenant or another one.
// `eep` is the equipment profile: how to decode its telegrams (src/profiles/eep.ts).
@Schema({ timestamps: true })
export class Device {
  @Prop({ type: Types.ObjectId, required: true })
  tenantId: Types.ObjectId;

  @Prop({ required: true, match: /^[0-9A-F]{8}$/ })
  eurid: string;

  @Prop({ required: true, enum: Object.keys(PROFILES) })
  eep: string;

  @Prop({ required: true })
  name: string;

  @Prop()
  location?: string;

  // Denormalised "current state", so a dashboard needn't query the time series.
  @Prop()
  lastSeenAt?: Date;

  @Prop({ type: Object })
  lastValues?: Record<string, number | boolean>;

  @Prop()
  lastRssi?: number;

  // null while the device is live. Rows from before soft delete have no field at
  // all; `deletedAt: null` matches those too, so they need no migration.
  @Prop({ type: Date, default: null })
  deletedAt: Date | null;
}

export const DeviceSchema = SchemaFactory.createForClass(Device);
// One live device per radio ID. Partial, so soft-deleted copies don't count and the
// same EURID can be commissioned again. Queries must say `deletedAt: null` to use it.
// It replaced a plain unique index, eurid_1, which DevicesService drops at startup.
DeviceSchema.index(
  { eurid: 1 },
  {
    unique: true,
    name: LIVE_EURID_INDEX,
    partialFilterExpression: { deletedAt: null },
  },
);
// A tenant's device list, sorted by name. Also serves "this tenant's device X".
DeviceSchema.index({ tenantId: 1, name: 1, eurid: 1 });
