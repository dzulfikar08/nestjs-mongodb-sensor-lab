import { Controller, Get, ServiceUnavailableException } from '@nestjs/common';
import { InjectConnection } from '@nestjs/mongoose';
import { SkipThrottle } from '@nestjs/throttler';
import {
  ApiOkResponse,
  ApiServiceUnavailableResponse,
  ApiTags,
} from '@nestjs/swagger';
import { ErrorResponseDto } from '@/common/error-response.dto.js';
import mongoose from 'mongoose';

// Probes poll these every few seconds; they never count against the rate limit.
@SkipThrottle()
@ApiTags('health')
@Controller()
export class HealthController {
  constructor(
    @InjectConnection() private readonly connection: mongoose.Connection,
  ) {}

  // Liveness: the process answers. Never touches the database.
  @Get('health')
  @ApiOkResponse({ schema: { example: { status: 'ok' } } })
  health() {
    return { status: 'ok' };
  }

  // Readiness: MongoDB answers too.
  @Get('ready')
  @ApiOkResponse({ schema: { example: { status: 'ok' } } })
  @ApiServiceUnavailableResponse({
    type: ErrorResponseDto,
    description: 'MongoDB does not answer',
  })
  async ready() {
    try {
      await this.connection.db!.admin().ping();
      return { status: 'ok' };
    } catch {
      throw new ServiceUnavailableException('database unavailable');
    }
  }
}
