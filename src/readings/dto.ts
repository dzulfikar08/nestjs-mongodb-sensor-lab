import { ApiProperty, ApiPropertyOptional } from '@nestjs/swagger';
import { Type } from 'class-transformer';
import {
  IsDate,
  IsIn,
  IsInt,
  IsOptional,
  IsString,
  Max,
  Min,
} from 'class-validator';

export const BUCKETS = {
  '1m': { unit: 'minute', binSize: 1 },
  '5m': { unit: 'minute', binSize: 5 },
  '15m': { unit: 'minute', binSize: 15 },
  '1h': { unit: 'hour', binSize: 1 },
  '1d': { unit: 'day', binSize: 1 },
} as const;
export type Bucket = keyof typeof BUCKETS;

export class LatestQueryDto {
  @ApiPropertyOptional({ default: 20, minimum: 1, maximum: 500 })
  @IsOptional()
  @Type(() => Number)
  @IsInt()
  @Min(1)
  @Max(500)
  limit: number = 20;
}

export class SeriesQueryDto {
  @ApiProperty({
    description:
      'Field to aggregate, e.g. temperatureC. Booleans average to a 0..1 share.',
  })
  @IsString()
  field: string;

  @ApiPropertyOptional({ description: 'ISO date; default 24 h before `to`' })
  @IsOptional()
  @Type(() => Date)
  @IsDate()
  from?: Date;

  @ApiPropertyOptional({ description: 'ISO date; default now' })
  @IsOptional()
  @Type(() => Date)
  @IsDate()
  to?: Date;

  @ApiPropertyOptional({ enum: Object.keys(BUCKETS), default: '15m' })
  @IsOptional()
  @IsIn(Object.keys(BUCKETS))
  bucket: Bucket = '15m';
}

export class ReadingDto {
  @ApiProperty() ts: Date;
  @ApiProperty({
    example: { co2Ppm: 640, humidityPct: 45.5, temperatureC: 22.4 },
  })
  values: Record<string, number | boolean>;
  @ApiPropertyOptional({ example: -62 }) rssi?: number;
  @ApiPropertyOptional({ example: 'gw-1' }) gatewayId?: string;
}

export class SeriesPointDto {
  @ApiProperty() t: Date;
  @ApiProperty({ nullable: true, type: Number }) avg: number | null;
  @ApiProperty({ nullable: true, type: Number }) min: number | null;
  @ApiProperty({ nullable: true, type: Number }) max: number | null;
  @ApiProperty() count: number;
}

export class SeriesDto {
  @ApiProperty() device: string;
  @ApiProperty() field: string;
  @ApiProperty() from: Date;
  @ApiProperty() to: Date;
  @ApiProperty({ enum: Object.keys(BUCKETS) }) bucket: Bucket;
  @ApiProperty({ type: [SeriesPointDto] }) points: SeriesPointDto[];
}
