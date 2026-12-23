import { ApiProperty, ApiPropertyOptional } from '@nestjs/swagger';
import {
  IsIn,
  IsInt,
  Max,
  Min,
  IsNotEmpty,
  IsOptional,
  IsString,
  Matches,
  MaxLength,
} from 'class-validator';
import { Transform, Type } from 'class-transformer';
import { PROFILES } from '@/profiles/eep.js';
import { Device } from './device.schema.js';
import type { DiscoveredDevice } from './discovered-device.schema.js';

export class CommissionDeviceDto {
  @ApiProperty({
    example: '0501A2B3',
    description: '32-bit radio ID, 8 hex digits',
  })
  @Transform(({ value }: { value: unknown }) =>
    typeof value === 'string' ? value.toUpperCase() : value,
  )
  @Matches(/^[0-9A-F]{8}$/, { message: 'eurid must be 8 hex digits' })
  eurid: string;

  @ApiProperty({ enum: Object.keys(PROFILES), example: 'A5-09-04' })
  @IsIn(Object.keys(PROFILES))
  eep: string;

  @ApiProperty({ example: 'Meeting room 3 air quality' })
  @IsString()
  @IsNotEmpty()
  @MaxLength(100)
  name: string;

  @ApiPropertyOptional({ example: 'Floor 2' })
  @IsOptional()
  @IsString()
  @MaxLength(100)
  location?: string;
}

// Lists are paged: a tenant with thousands of devices gets them in pages, not one
// response that grows without bound.
export class ListQueryDto {
  @ApiPropertyOptional({ default: 100, minimum: 1, maximum: 1000 })
  @IsOptional()
  @Type(() => Number)
  @IsInt()
  @Min(1)
  @Max(1000)
  limit: number = 100;

  @ApiPropertyOptional({
    default: 0,
    minimum: 0,
    description: 'Devices to skip; the next page starts at offset + limit',
  })
  @IsOptional()
  @Type(() => Number)
  @IsInt()
  @Min(0)
  @Max(100_000)
  offset: number = 0;
}

// What the API returns for a device: no internal ids or Mongo fields.
export class DeviceDto {
  @ApiProperty({ example: '0501A2B3' }) eurid: string;
  @ApiProperty({ example: 'A5-09-04' }) eep: string;
  @ApiProperty({ example: 'Meeting room 3 air quality' }) name: string;
  @ApiPropertyOptional({ example: 'Floor 2' }) location?: string;
  @ApiPropertyOptional() lastSeenAt?: Date;
  @ApiPropertyOptional({
    example: { co2Ppm: 640, humidityPct: 45.5, temperatureC: 22.4 },
  })
  lastValues?: Record<string, number | boolean>;
  @ApiPropertyOptional({ example: -62 }) lastRssi?: number;
  @ApiPropertyOptional({ description: 'Set only on deleted devices' })
  deletedAt?: Date;

  static from(device: Device): DeviceDto {
    return {
      eurid: device.eurid,
      eep: device.eep,
      name: device.name,
      location: device.location,
      lastSeenAt: device.lastSeenAt,
      lastValues: device.lastValues,
      lastRssi: device.lastRssi,
      deletedAt: device.deletedAt ?? undefined,
    };
  }
}

// A radio heard but not commissioned (GET /ingest/discovered).
export class DiscoveredDeviceDto {
  @ApiProperty({ example: '0581A3F2' }) eurid: string;
  @ApiProperty({ example: 'A5', description: 'Telegram type it last sent' })
  rorg: string;
  @ApiProperty() firstSeenAt: Date;
  @ApiProperty() lastSeenAt: Date;
  @ApiProperty({ description: "Telegrams heard, every gateway's copy counted" })
  count: number;
  @ApiPropertyOptional({ example: 'gw-1', description: 'Last heard by' })
  gatewayId?: string;
  @ApiPropertyOptional({ example: -71 }) rssi?: number;

  static from(d: DiscoveredDevice): DiscoveredDeviceDto {
    return {
      eurid: d._id,
      rorg: d.rorg,
      firstSeenAt: d.firstSeenAt,
      lastSeenAt: d.lastSeenAt,
      count: d.count,
      gatewayId: d.gatewayId,
      rssi: d.rssi,
    };
  }
}
