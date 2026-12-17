import { Prop, Schema, SchemaFactory } from '@nestjs/mongoose';
import { HydratedDocument, Types } from 'mongoose';
import { PROFILES } from '../profiles/eep.js';

export type DeviceDocument = HydratedDocument<Device>;

// A commissioned sensor. The EURID is the 32-bit radio ID printed on the device
// (8 hex digits); a radio ID can belong to only one tenant at a time.
// `eep` is the equipment profile: how to decode its telegrams (src/profiles/eep.ts).
@Schema({ timestamps: true })
export class Device {
  @Prop({ type: Types.ObjectId, required: true })
  tenantId: Types.ObjectId;

  @Prop({ required: true, unique: true, match: /^[0-9A-F]{8}$/ })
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
}

export const DeviceSchema = SchemaFactory.createForClass(Device);
// A tenant's device list, sorted by name. Also serves "this tenant's device X".
DeviceSchema.index({ tenantId: 1, name: 1 });
