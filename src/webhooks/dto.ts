import { ApiProperty, ApiPropertyOptional } from '@nestjs/swagger';
import { Transform } from 'class-transformer';
import {
  IsIn,
  IsNumber,
  IsOptional,
  IsString,
  IsUrl,
  Matches,
  MaxLength,
} from 'class-validator';
import { PROFILES } from '@/profiles/eep.js';
import {
  DELIVERY_STATUSES,
  OPS,
  type DeliveryStatus,
  type Op,
  type Webhook,
  type WebhookDelivery,
} from './webhook.schema.js';

// Every value any profile decodes; the service checks it against the device's own
// profile when a device is given.
export const FIELDS = [
  ...new Set(Object.values(PROFILES).flatMap((p) => p.fields)),
].sort();

export class CreateWebhookDto {
  @ApiProperty({
    example: 'https://example.com/hooks/sensorgrid',
    description:
      'https only. Private, loopback and cloud metadata addresses are refused when sending.',
  })
  @IsUrl({
    protocols: ['https', 'http'],
    require_protocol: true,
    require_tld: false,
  })
  @MaxLength(2000)
  url: string;

  @ApiProperty({ enum: FIELDS, example: 'co2Ppm' })
  @IsIn(FIELDS)
  field: string;

  @ApiProperty({ enum: OPS, example: '>' })
  @IsIn(OPS)
  op: Op;

  @ApiProperty({
    example: 1000,
    description: 'Yes/no values compare as 1 and 0',
  })
  @IsNumber({ allowNaN: false, allowInfinity: false })
  threshold: number;

  @ApiPropertyOptional({
    example: '0501A2B3',
    description: 'Only this device; leave out for every device of the tenant',
  })
  @IsOptional()
  @IsString()
  @Transform(({ value }: { value: unknown }) =>
    typeof value === 'string' ? value.toUpperCase() : value,
  )
  @Matches(/^[0-9A-F]{8}$/, { message: 'deviceId must be 8 hex digits' })
  deviceId?: string;
}

export class WebhookDto {
  @ApiProperty({ example: '6b2c0f1e8a4d2b0012345678' }) id: string;
  @ApiProperty({ example: 'https://example.com/hooks/sensorgrid' })
  url: string;
  @ApiProperty({ example: 'co2Ppm' }) field: string;
  @ApiProperty({ enum: OPS, example: '>' }) op: Op;
  @ApiProperty({ example: 1000 }) threshold: number;
  @ApiPropertyOptional({ example: '0501A2B3' }) deviceId?: string;
  @ApiProperty() createdAt: Date;

  static from(w: Omit<Webhook, 'secret'>): WebhookDto {
    return {
      id: w._id.toHexString(),
      url: w.url,
      field: w.field,
      op: w.op,
      threshold: w.threshold,
      deviceId: w.deviceId,
      createdAt: w.createdAt,
    };
  }
}

export class CreatedWebhookDto extends WebhookDto {
  @ApiProperty({
    example: 'whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw',
    description:
      'Signing secret (Standard Webhooks). Shown only now: delete and create the webhook again to replace it.',
  })
  secret: string;

  static withSecret(w: Webhook): CreatedWebhookDto {
    return { ...WebhookDto.from(w), secret: w.secret };
  }
}

export class WebhookDeliveryDto {
  @ApiProperty({
    example: 'msg_6b2c0f1e8a4d2b0012345679',
    description: 'The webhook-id header: the same on every retry',
  })
  id: string;
  @ApiProperty({ example: 'threshold.crossed' }) type: string;
  @ApiProperty({ enum: DELIVERY_STATUSES }) status: DeliveryStatus;
  @ApiProperty({ example: 1 }) attempts: number;
  @ApiPropertyOptional({ description: 'When it is tried again, if pending' })
  nextAttemptAt?: Date;
  @ApiPropertyOptional({ example: 200, description: 'Last HTTP status' })
  lastStatus?: number;
  @ApiPropertyOptional({ example: 'connect ECONNREFUSED' })
  lastError?: string;
  @ApiProperty() createdAt: Date;
  @ApiPropertyOptional() deliveredAt?: Date;
  @ApiProperty({
    example: '{"type":"threshold.crossed","deviceId":"0501A2B3"}',
    description: 'The body as sent',
  })
  body: string;

  static from(d: WebhookDelivery): WebhookDeliveryDto {
    return {
      id: messageId(d),
      type: d.type,
      status: d.status,
      attempts: d.attempts,
      nextAttemptAt: d.status === 'pending' ? d.nextAttemptAt : undefined,
      lastStatus: d.lastStatus,
      lastError: d.lastError,
      createdAt: d.createdAt,
      deliveredAt: d.deliveredAt,
      body: d.body,
    };
  }
}

export const messageId = (d: Pick<WebhookDelivery, '_id'>) =>
  `msg_${d._id.toHexString()}`;
