import { Prop, Schema, SchemaFactory } from '@nestjs/mongoose';
import { Types } from 'mongoose';

// A door or window left open too long, raised by the Flink job when a contact sensor
// has reported "open" for longer than its threshold, and closed when it reports
// "closed" again. _id is device|openedAt, so the job's repeats overwrite.
@Schema({ collection: 'alerts', versionKey: false })
export class Alert {
  @Prop({ type: String })
  _id: string;

  @Prop({ type: Types.ObjectId, required: true })
  tenantId: Types.ObjectId;

  @Prop({ required: true })
  deviceId: string;

  @Prop({ type: String, default: null })
  room: string | null;

  @Prop({ required: true })
  kind: string; // door-open-too-long

  @Prop({ required: true })
  openedAt: Date;

  @Prop()
  raisedAt?: Date;

  @Prop({ type: Date, default: null })
  closedAt: Date | null;
}

export const AlertSchema = SchemaFactory.createForClass(Alert);
AlertSchema.index({ tenantId: 1, closedAt: 1, openedAt: -1 });
