import { Prop, Schema, SchemaFactory } from '@nestjs/mongoose';
import { Types } from 'mongoose';

export const OPS = ['>', '<'] as const;
export type Op = (typeof OPS)[number];

// A tenant's rule: POST to `url` when `field op threshold` becomes true for one of
// its devices (threshold.crossed), and when it stops being true (threshold.cleared).
@Schema({ collection: 'webhooks', versionKey: false })
export class Webhook {
  _id: Types.ObjectId;

  @Prop({ type: Types.ObjectId, required: true, index: true })
  tenantId: Types.ObjectId;

  @Prop({ required: true })
  url: string;

  // A reading value, such as co2Ppm. Yes/no values compare as 1 and 0.
  @Prop({ required: true })
  field: string;

  @Prop({ type: String, required: true, enum: OPS })
  op: Op;

  @Prop({ required: true })
  threshold: number;

  // Only this device; unset: every device of the tenant that has the field.
  @Prop()
  deviceId?: string;

  // The signing key, a Standard Webhooks "whsec_" secret. Stored as is, unlike API
  // keys (hashed): signing needs it. Returned once, when the webhook is created.
  @Prop({ required: true })
  secret: string;

  @Prop({ required: true })
  createdAt: Date;
}

export const WebhookSchema = SchemaFactory.createForClass(Webhook);

// Each webhook's last answer per device, so a crossing is sent once, not with every
// reading above the threshold. `at` is the reading's time: an older reading that
// arrives late (another pod, a redelivery) can't flip it back.
@Schema({ collection: 'webhook_states', versionKey: false })
export class WebhookState {
  // `${webhookId}:${deviceId}`
  @Prop({ type: String, required: true })
  _id: string;

  @Prop({ required: true })
  above: boolean;

  @Prop({ required: true })
  at: Date;
}

export const WebhookStateSchema = SchemaFactory.createForClass(WebhookState);

export const DELIVERY_STATUSES = ['pending', 'delivered', 'failed'] as const;
export type DeliveryStatus = (typeof DELIVERY_STATUSES)[number];
const DELIVERY_TTL_S = 7 * 24 * 60 * 60;

// One message to one webhook, from creation until it's delivered or given up. The
// queue and the log in one: the worker leases due ones (lockedUntil, owner).
@Schema({ collection: 'webhook_deliveries', versionKey: false })
export class WebhookDelivery {
  _id: Types.ObjectId;

  @Prop({ type: Types.ObjectId, required: true })
  webhookId: Types.ObjectId;

  @Prop({ type: Types.ObjectId, required: true })
  tenantId: Types.ObjectId;

  @Prop({ required: true })
  type: string;

  // Exactly the bytes that are signed and sent, on every attempt.
  @Prop({ required: true })
  body: string;

  @Prop({ type: String, required: true, enum: DELIVERY_STATUSES })
  status: DeliveryStatus;

  @Prop({ required: true, default: 0 })
  attempts: number;

  @Prop({ required: true })
  nextAttemptAt: Date;

  @Prop({ required: true, default: () => new Date(0) })
  lockedUntil: Date;

  @Prop()
  owner?: string;

  // The last attempt: the endpoint's status code, or why there was none.
  @Prop()
  lastStatus?: number;

  @Prop()
  lastError?: string;

  @Prop({ required: true })
  createdAt: Date;

  @Prop()
  deliveredAt?: Date;
}

export const WebhookDeliverySchema =
  SchemaFactory.createForClass(WebhookDelivery);
// The worker's query: due pending deliveries.
WebhookDeliverySchema.index({ status: 1, nextAttemptAt: 1 });
// A webhook's log, newest first.
WebhookDeliverySchema.index({ webhookId: 1, createdAt: -1 });
WebhookDeliverySchema.index(
  { createdAt: 1 },
  { expireAfterSeconds: DELIVERY_TTL_S },
);
