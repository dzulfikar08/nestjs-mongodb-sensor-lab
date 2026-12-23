import {
  Controller,
  Get,
  HttpCode,
  Post,
  Query,
  UseGuards,
} from '@nestjs/common';
import {
  ApiHeader,
  ApiOkResponse,
  ApiTags,
  ApiUnauthorizedResponse,
} from '@nestjs/swagger';
import { ErrorResponseDto } from '@/common/error-response.dto.js';
import { AdminGuard } from '@/common/admin.guard.js';
import { DiscoveredDevicesService } from '@/devices/discovered-devices.service.js';
import { DiscoveredDeviceDto, ListQueryDto } from '@/devices/dto.js';
import { ReadingsWriter } from '@/readings/readings.writer.js';
import { TelegramProcessor } from './telegram-processor.js';

@ApiTags('ingest')
@ApiHeader({ name: 'x-admin-token', required: true })
@ApiUnauthorizedResponse({
  type: ErrorResponseDto,
  description: 'Missing or wrong x-admin-token',
})
@UseGuards(AdminGuard)
@Controller('ingest')
export class IngestController {
  constructor(
    private readonly processor: TelegramProcessor,
    private readonly writer: ReadingsWriter,
    private readonly discovered: DiscoveredDevicesService,
  ) {}

  @Get('stats')
  @ApiOkResponse({ description: 'Write mode and ingest counters' })
  stats() {
    return { mode: this.writer.mode, ...this.processor.stats };
  }

  // Radios heard that no tenant has commissioned, most recently heard first. The
  // operator's, not a tenant's: a radio has no tenant until it is commissioned, and
  // gateways belong to none, so a tenant's list would show everyone's neighbours.
  @Get('discovered')
  @ApiOkResponse({ type: [DiscoveredDeviceDto] })
  async listDiscovered(
    @Query() page: ListQueryDto,
  ): Promise<DiscoveredDeviceDto[]> {
    return (await this.discovered.list(page)).map((d) =>
      DiscoveredDeviceDto.from(d),
    );
  }

  // Landing mode: copy everything waiting into the time series now.
  @Post('compact')
  @HttpCode(200)
  @ApiOkResponse({ schema: { example: { moved: 12000, secs: 0.42 } } })
  async compact() {
    const t0 = performance.now();
    const { moved } = await this.writer.compact();
    return {
      moved,
      secs: Number(((performance.now() - t0) / 1000).toFixed(2)),
    };
  }
}
