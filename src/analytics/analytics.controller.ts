import { Controller, Get, Query, UseGuards } from '@nestjs/common';
import {
  ApiBadRequestResponse,
  ApiExtraModels,
  ApiOkResponse,
  ApiOperation,
  ApiSecurity,
  ApiTags,
  ApiUnauthorizedResponse,
} from '@nestjs/swagger';
import { ApiKeyGuard, TenantId } from '@/common/api-key.guard.js';
import { ErrorResponseDto } from '@/common/error-response.dto.js';
import { AnalyticsService } from './analytics.service.js';
import {
  AlertDto,
  AlertsQueryDto,
  FieldStatsDto,
  FlagStatsDto,
  RoomStatsDto,
  RoomStatsQueryDto,
} from './dto.js';

// Results of the Flink job (README "Kafka and Flink"). Empty unless the Kafka path
// runs: nothing else computes them.
@ApiTags('analytics')
// RoomStatsDto refers to these by $ref.
@ApiExtraModels(FieldStatsDto, FlagStatsDto)
@ApiSecurity('api-key')
@ApiUnauthorizedResponse({
  type: ErrorResponseDto,
  description: 'Missing or unknown x-api-key',
})
@UseGuards(ApiKeyGuard)
@Controller()
export class AnalyticsController {
  constructor(private readonly analytics: AnalyticsService) {}

  @Get('rooms/stats')
  @ApiOperation({
    summary: 'Per-room statistics per time window, newest first',
    description:
      'Computed by the Flink job from the readings (5-minute windows by default). Filled only by the Kafka path.',
  })
  @ApiOkResponse({ type: [RoomStatsDto] })
  @ApiBadRequestResponse({
    type: ErrorResponseDto,
    description: 'from not before to, range over 31 days, or invalid limit',
  })
  roomStats(
    @TenantId() tenantId: string,
    @Query() q: RoomStatsQueryDto,
  ): Promise<RoomStatsDto[]> {
    return this.analytics.roomStats(tenantId, q);
  }

  @Get('alerts')
  @ApiOperation({
    summary: 'Doors and windows left open too long, newest first',
    description:
      'Raised by the Flink job when a contact sensor reports open for longer than its threshold. Filled only by the Kafka path.',
  })
  @ApiOkResponse({ type: [AlertDto] })
  @ApiBadRequestResponse({
    type: ErrorResponseDto,
    description: 'Invalid state or limit',
  })
  alerts(
    @TenantId() tenantId: string,
    @Query() q: AlertsQueryDto,
  ): Promise<AlertDto[]> {
    return this.analytics.listAlerts(tenantId, q);
  }
}
