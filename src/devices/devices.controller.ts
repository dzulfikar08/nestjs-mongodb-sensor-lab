import {
  Body,
  Controller,
  Delete,
  Get,
  HttpCode,
  Param,
  Post,
  Query,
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
import { ErrorResponseDto } from '@/common/error-response.dto.js';
import { ApiKeyGuard, TenantId } from '@/common/api-key.guard.js';
import { DevicesService } from './devices.service.js';
import { CommissionDeviceDto, DeviceDto, ListQueryDto } from './dto.js';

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
  @ApiBadRequestResponse({
    type: ErrorResponseDto,
    description: 'Invalid limit or offset',
  })
  async list(
    @TenantId() tenantId: string,
    @Query() page: ListQueryDto,
  ): Promise<DeviceDto[]> {
    return (await this.devices.list(tenantId, page)).map((d) =>
      DeviceDto.from(d),
    );
  }

  // Declared before ':eurid' so 'deleted' isn't taken for a radio ID.
  @Get('deleted')
  @ApiOkResponse({
    type: [DeviceDto],
    description: 'Soft-deleted devices, newest first',
  })
  @ApiBadRequestResponse({
    type: ErrorResponseDto,
    description: 'Invalid limit or offset',
  })
  async listDeleted(
    @TenantId() tenantId: string,
    @Query() page: ListQueryDto,
  ): Promise<DeviceDto[]> {
    return (await this.devices.listDeleted(tenantId, page)).map((d) =>
      DeviceDto.from(d),
    );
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
  @ApiNoContentResponse({
    description: 'Soft-deleted: listed under /devices/deleted, can be restored',
  })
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

  @Post(':eurid/restore')
  @HttpCode(200)
  @ApiOkResponse({ type: DeviceDto })
  @ApiNotFoundResponse({
    type: ErrorResponseDto,
    description: 'No deleted device with this EURID for this tenant',
  })
  @ApiConflictResponse({
    type: ErrorResponseDto,
    description: 'The EURID has been commissioned again since the delete',
  })
  async restore(
    @TenantId() tenantId: string,
    @Param('eurid') eurid: string,
  ): Promise<DeviceDto> {
    return DeviceDto.from(await this.devices.restore(tenantId, eurid));
  }
}
