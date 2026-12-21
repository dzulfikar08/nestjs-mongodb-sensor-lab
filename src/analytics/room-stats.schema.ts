import { Prop, Schema, SchemaFactory } from '@nestjs/mongoose';
import { Types } from 'mongoose';

export interface FieldStats {
  avg: number;
  min: number;
  max: number;
  count: number;
}
export interface FlagStats {
  share: number; // fraction of readings where it was true, 0..1
  count: number;
}

// One room's readings over one window, computed by the Flink job (flink/) and stored
// by StreamResultsConsumer. _id is tenant|room|windowStart: the job's output is at least
// once, and a repeat overwrites the same document.
@Schema({ collection: 'room_stats', versionKey: false })
export class RoomStats {
  @Prop({ type: String })
  _id: string;

  @Prop({ type: Types.ObjectId, required: true })
  tenantId: Types.ObjectId;

  @Prop({ required: true })
  room: string;

  @Prop({ required: true })
  windowStart: Date;

  @Prop({ required: true })
  windowEnd: Date;

  @Prop({ required: true })
  readings: number;

  @Prop({ required: true })
  devices: number;

  @Prop({ type: Object, required: true })
  fields: Record<string, FieldStats>;

  @Prop({ type: Object, required: true })
  flags: Record<string, FlagStats>;
}

export const RoomStatsSchema = SchemaFactory.createForClass(RoomStats);
RoomStatsSchema.index({ tenantId: 1, room: 1, windowStart: -1 });
// Kept as long as raw readings are (reading.schema.ts).
RoomStatsSchema.index(
  { windowEnd: 1 },
  { expireAfterSeconds: 60 * 60 * 24 * 30 },
);
