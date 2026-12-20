import { Controller, Get, Param, Query, UseGuards } from '@nestjs/common';
import {
  ApiBadRequestResponse,
  ApiNotFoundResponse,
  ApiOkResponse,
  ApiSecurity,
  ApiTags,
  ApiUnauthorizedResponse,
} from '@nestjs/swagger';
import { ErrorResponseDto } from '../common/error-response.dto.js';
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
@ApiUnauthorizedResponse({
  type: ErrorResponseDto,
  description: 'Missing or unknown x-api-key',
})
@ApiNotFoundResponse({
  type: ErrorResponseDto,
  description: 'No such device for this tenant',
})
@UseGuards(ApiKeyGuard)
@Controller('devices/:eurid/readings')
export class ReadingsController {
  constructor(private readonly readings: ReadingsService) {}

  @Get()
  @ApiOkResponse({ type: [ReadingDto] })
  @ApiBadRequestResponse({
    type: ErrorResponseDto,
    description: 'Invalid limit',
  })
  latest(
    @TenantId() tenantId: string,
    @Param('eurid') eurid: string,
    @Query() q: LatestQueryDto,
  ): Promise<ReadingDto[]> {
    return this.readings.latest(tenantId, eurid, q.limit);
  }

  @Get('series')
  @ApiOkResponse({ type: SeriesDto })
  @ApiBadRequestResponse({
    type: ErrorResponseDto,
    description:
      'Field not in the device profile, from not before to, range over 31 days, or unknown bucket',
  })
  series(
    @TenantId() tenantId: string,
    @Param('eurid') eurid: string,
    @Query() q: SeriesQueryDto,
  ): Promise<SeriesDto> {
    return this.readings.series(tenantId, eurid, q);
  }
}
