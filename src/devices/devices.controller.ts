import {
  Body,
  Controller,
  Delete,
  Get,
  HttpCode,
  Param,
  Post,
  UseGuards,
} from '@nestjs/common';
import {
  ApiBadRequestResponse,
  ApiConflictResponse,
  ApiCreatedResponse,
  ApiNoContentResponse,
  ApiNotFoundResponse,
  ApiOkResponse,
  ApiSecurity,
  ApiTags,
  ApiUnauthorizedResponse,
} from '@nestjs/swagger';
import { ErrorResponseDto } from '../common/error-response.dto.js';
import { ApiKeyGuard, TenantId } from '../common/api-key.guard.js';
import { DevicesService } from './devices.service.js';
import { CommissionDeviceDto, DeviceDto } from './dto.js';

@ApiTags('devices')
@ApiSecurity('api-key')
@ApiUnauthorizedResponse({
  type: ErrorResponseDto,
  description: 'Missing or unknown x-api-key',
})
@UseGuards(ApiKeyGuard)
@Controller('devices')
export class DevicesController {
  constructor(private readonly devices: DevicesService) {}

  @Post()
  @ApiCreatedResponse({ type: DeviceDto })
  @ApiBadRequestResponse({
    type: ErrorResponseDto,
    description: 'Invalid body, unknown field or EEP',
  })
  @ApiConflictResponse({
    type: ErrorResponseDto,
    description: 'EURID already commissioned',
  })
  async commission(
    @TenantId() tenantId: string,
    @Body() dto: CommissionDeviceDto,
  ): Promise<DeviceDto> {
    return DeviceDto.from(await this.devices.commission(tenantId, dto));
  }

  @Get()
  @ApiOkResponse({ type: [DeviceDto] })
  async list(@TenantId() tenantId: string): Promise<DeviceDto[]> {
    return (await this.devices.list(tenantId)).map((d) => DeviceDto.from(d));
  }

  @Get(':eurid')
  @ApiOkResponse({ type: DeviceDto })
  @ApiNotFoundResponse({
    type: ErrorResponseDto,
    description: 'No such device for this tenant',
  })
  async get(
    @TenantId() tenantId: string,
    @Param('eurid') eurid: string,
  ): Promise<DeviceDto> {
    return DeviceDto.from(await this.devices.get(tenantId, eurid));
  }

  @Delete(':eurid')
  @HttpCode(204)
  @ApiNoContentResponse()
  @ApiNotFoundResponse({
    type: ErrorResponseDto,
    description: 'No such device for this tenant',
  })
  remove(
    @TenantId() tenantId: string,
    @Param('eurid') eurid: string,
  ): Promise<void> {
    return this.devices.remove(tenantId, eurid);
  }
}
