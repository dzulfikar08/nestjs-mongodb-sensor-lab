import { Body, Controller, Post, UseGuards } from '@nestjs/common';
import {
  ApiBadRequestResponse,
  ApiCreatedResponse,
  ApiHeader,
  ApiTags,
  ApiUnauthorizedResponse,
} from '@nestjs/swagger';
import { ErrorResponseDto } from '../common/error-response.dto.js';
import { AdminGuard } from '../common/admin.guard.js';
import { CreatedTenantDto, CreateTenantDto } from './dto.js';
import { TenantsService } from './tenants.service.js';

@ApiTags('tenants')
@ApiHeader({ name: 'x-admin-token', required: true })
@ApiUnauthorizedResponse({
  type: ErrorResponseDto,
  description: 'Missing or wrong x-admin-token',
})
@UseGuards(AdminGuard)
@Controller('tenants')
export class TenantsController {
  constructor(private readonly tenants: TenantsService) {}

  @Post()
  @ApiCreatedResponse({ type: CreatedTenantDto })
  @ApiBadRequestResponse({
    type: ErrorResponseDto,
    description: 'Invalid body',
  })
  create(@Body() body: CreateTenantDto): Promise<CreatedTenantDto> {
    return this.tenants.create(body.name);
  }
}
