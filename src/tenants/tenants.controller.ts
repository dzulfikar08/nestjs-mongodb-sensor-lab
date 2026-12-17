import { Body, Controller, Post, UseGuards } from '@nestjs/common';
import { ApiCreatedResponse, ApiHeader, ApiTags } from '@nestjs/swagger';
import { AdminGuard } from '../common/admin.guard.js';
import { CreatedTenantDto, CreateTenantDto } from './dto.js';
import { TenantsService } from './tenants.service.js';

@ApiTags('tenants')
@ApiHeader({ name: 'x-admin-token', required: true })
@UseGuards(AdminGuard)
@Controller('tenants')
export class TenantsController {
  constructor(private readonly tenants: TenantsService) {}

  @Post()
  @ApiCreatedResponse({ type: CreatedTenantDto })
  create(@Body() body: CreateTenantDto): Promise<CreatedTenantDto> {
    return this.tenants.create(body.name);
  }
}
