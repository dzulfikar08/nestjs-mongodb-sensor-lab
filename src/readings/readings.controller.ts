import { Controller, Get, Param, Query, UseGuards } from '@nestjs/common';
import { ApiOkResponse, ApiSecurity, ApiTags } from '@nestjs/swagger';
import { ApiKeyGuard, TenantId } from '../common/api-key.guard.js';
import {
  LatestQueryDto,
  ReadingDto,
  SeriesDto,
  SeriesQueryDto,
} from './dto.js';
import { ReadingsService } from './readings.service.js';

@ApiTags('readings')
@ApiSecurity('api-key')
@UseGuards(ApiKeyGuard)
@Controller('devices/:eurid/readings')
export class ReadingsController {
  constructor(private readonly readings: ReadingsService) {}

  @Get()
  @ApiOkResponse({ type: [ReadingDto] })
  latest(
    @TenantId() tenantId: string,
    @Param('eurid') eurid: string,
    @Query() q: LatestQueryDto,
  ): Promise<ReadingDto[]> {
    return this.readings.latest(tenantId, eurid, q.limit);
  }

  @Get('series')
  @ApiOkResponse({ type: SeriesDto })
  series(
    @TenantId() tenantId: string,
    @Param('eurid') eurid: string,
    @Query() q: SeriesQueryDto,
  ): Promise<SeriesDto> {
    return this.readings.series(tenantId, eurid, q);
  }
}
