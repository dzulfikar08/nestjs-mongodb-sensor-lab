import { Prop, Schema, SchemaFactory } from '@nestjs/mongoose';
import { Types } from 'mongoose';

// A MongoDB time-series collection. Mongo groups documents with the same `meta`
// into compressed buckets ordered by `ts`, so `meta` must describe the series
// (which tenant, which device), not change on every reading.
@Schema({
  collection: 'readings',
  versionKey: false,
  timeseries: { timeField: 'ts', metaField: 'meta', granularity: 'seconds' },
  expireAfterSeconds: 60 * 60 * 24 * 30, // keep raw readings 30 days
})
export class Reading {
  @Prop({ required: true })
  ts: Date;

  @Prop({
    type: { tenantId: Types.ObjectId, deviceId: String, eep: String },
    _id: false,
    required: true,
  })
  meta: { tenantId: Types.ObjectId; deviceId: string; eep: string };

  @Prop({ type: Object, required: true })
  values: Record<string, number | boolean>;

  @Prop()
  rssi?: number;

  @Prop()
  gatewayId?: string;
}

export const ReadingSchema = SchemaFactory.createForClass(Reading);
// Secondary index for "one device over a time range", the most common query.
ReadingSchema.index({ 'meta.tenantId': 1, 'meta.deviceId': 1, ts: -1 });
