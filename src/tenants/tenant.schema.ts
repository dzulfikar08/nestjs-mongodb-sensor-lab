import { Prop, Schema, SchemaFactory } from '@nestjs/mongoose';
import { HydratedDocument } from 'mongoose';

export type TenantDocument = HydratedDocument<Tenant>;

// One customer of the platform. Every device and reading belongs to exactly one tenant.
@Schema({ timestamps: true })
export class Tenant {
  @Prop({ required: true })
  name: string;

  // Only a SHA-256 hash of the API key is stored; the key itself is shown once on creation.
  @Prop({ required: true, unique: true })
  apiKeyHash: string;
}

export const TenantSchema = SchemaFactory.createForClass(Tenant);
