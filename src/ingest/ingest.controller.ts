import { Controller, Get, HttpCode, Post, UseGuards } from '@nestjs/common';
import {
  ApiHeader,
  ApiOkResponse,
  ApiTags,
  ApiUnauthorizedResponse,
} from '@nestjs/swagger';
import { ErrorResponseDto } from '../common/error-response.dto.js';
import { AdminGuard } from '../common/admin.guard.js';
import { ReadingsWriter } from '../readings/readings.writer.js';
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
  ) {}

  @Get('stats')
  @ApiOkResponse({ description: 'Write mode and ingest counters' })
  stats() {
    return { mode: this.writer.mode, ...this.processor.stats };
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
