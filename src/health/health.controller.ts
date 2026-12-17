import { Controller, Get, ServiceUnavailableException } from '@nestjs/common';
import { InjectConnection } from '@nestjs/mongoose';
import { ApiTags } from '@nestjs/swagger';
import mongoose from 'mongoose';

@ApiTags('health')
@Controller()
export class HealthController {
  constructor(@InjectConnection() private readonly connection: mongoose.Connection) {}

  // Liveness: the process answers. Never touches the database.
  @Get('health')
  health() {
    return { status: 'ok' };
  }

  // Readiness: MongoDB answers too.
  @Get('ready')
  async ready() {
    try {
      await this.connection.db!.admin().ping();
      return { status: 'ok' };
    } catch {
      throw new ServiceUnavailableException('database unavailable');
    }
  }
}
