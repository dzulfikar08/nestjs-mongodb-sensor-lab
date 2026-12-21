import { ApiProperty, ApiPropertyOptional } from '@nestjs/swagger';
import { Type } from 'class-transformer';
import {
  IsDate,
  IsIn,
  IsInt,
  IsOptional,
  IsString,
  Max,
  MaxLength,
  Min,
} from 'class-validator';

export class RoomStatsQueryDto {
  @ApiPropertyOptional({
    description: 'Room (the devices\' location), e.g. "Floor 1". Default: all',
  })
  @IsOptional()
  @IsString()
  @MaxLength(200)
  room?: string;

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

  @ApiPropertyOptional({ default: 288, minimum: 1, maximum: 2000 })
  @IsOptional()
  @Type(() => Number)
  @IsInt()
  @Min(1)
  @Max(2000)
  limit: number = 288;
}

export class FieldStatsDto {
  @ApiProperty() avg: number;
  @ApiProperty() min: number;
  @ApiProperty() max: number;
  @ApiProperty({ description: 'Readings that had this field' }) count: number;
}

export class FlagStatsDto {
  @ApiProperty({ description: 'Share of readings where it was true, 0..1' })
  share: number;
  @ApiProperty({ description: 'Readings that had this field' }) count: number;
}

export class RoomStatsDto {
  @ApiProperty({ example: 'Floor 1' }) room: string;
  @ApiProperty() windowStart: Date;
  @ApiProperty() windowEnd: Date;
  @ApiProperty({ description: 'Readings in the window, repeats dropped' })
  readings: number;
  @ApiProperty({ description: 'Devices that sent at least one' })
  devices: number;
  @ApiProperty({
    description: 'Numeric fields, e.g. temperatureC, co2Ppm',
    type: 'object',
    additionalProperties: { $ref: '#/components/schemas/FieldStatsDto' },
  })
  fields: Record<string, FieldStatsDto>;
  @ApiProperty({
    description: 'Yes/no fields, e.g. motion, closed',
    type: 'object',
    additionalProperties: { $ref: '#/components/schemas/FlagStatsDto' },
  })
  flags: Record<string, FlagStatsDto>;
}

export class AlertsQueryDto {
  @ApiPropertyOptional({
    enum: ['open', 'all'],
    default: 'open',
    description: 'open: not closed yet',
  })
  @IsOptional()
  @IsIn(['open', 'all'])
  state: 'open' | 'all' = 'open';

  @ApiPropertyOptional({ default: 100, minimum: 1, maximum: 1000 })
  @IsOptional()
  @Type(() => Number)
  @IsInt()
  @Min(1)
  @Max(1000)
  limit: number = 100;
}

export class AlertDto {
  @ApiProperty({ example: 'door-open-too-long' }) kind: string;
  @ApiProperty({ example: '0581A3F2' }) deviceId: string;
  @ApiProperty({ type: String, nullable: true, example: 'Floor 2' })
  room: string | null;
  @ApiProperty() openedAt: Date;
  @ApiPropertyOptional({ description: 'When the threshold was passed' })
  raisedAt?: Date;
  @ApiProperty({
    type: Date,
    nullable: true,
    description: 'null while still open',
  })
  closedAt: Date | null;
}
