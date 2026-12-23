import { Prop, Schema, SchemaFactory } from '@nestjs/mongoose';

// How long a radio stays listed after it was last heard.
export const DISCOVERED_TTL_S = 7 * 24 * 60 * 60;

// A radio the gateways hear that no tenant has commissioned: an installer pressing
// a sensor's teach-in button, a new device not set up yet, or a neighbour's sensor.
// One document per EURID; the ingest updates it at most once per flush. Never tied to
// a tenant: gateways don't belong to one in this lab, so only the operator sees it.
@Schema({ collection: 'discovered_devices', versionKey: false })
export class DiscoveredDevice {
  // The EURID, so the ingest's upsert finds it by _id.
  @Prop({ type: String, required: true })
  _id: string;

  // Telegram type it last sent (A5, D5, F6, ...): a hint for the profile to pick.
  @Prop({ required: true })
  rorg: string;

  @Prop({ required: true })
  firstSeenAt: Date;

  @Prop({ required: true })
  lastSeenAt: Date;

  // Telegrams heard, every gateway's copy counted.
  @Prop({ required: true })
  count: number;

  // Where it was last heard, and how well.
  @Prop()
  gatewayId?: string;

  @Prop()
  rssi?: number;
}

export const DiscoveredDeviceSchema =
  SchemaFactory.createForClass(DiscoveredDevice);
// Radios not heard for a week drop out (MongoDB's TTL monitor deletes them).
DiscoveredDeviceSchema.index(
  { lastSeenAt: 1 },
  { expireAfterSeconds: DISCOVERED_TTL_S },
);
