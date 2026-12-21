import {
  Body,
  Controller,
  HttpCode,
  Param,
  Post,
  UseGuards,
} from '@nestjs/common';
import {
  ApiBadRequestResponse,
  ApiCreatedResponse,
  ApiHeader,
  ApiNotFoundResponse,
  ApiOkResponse,
  ApiTags,
  ApiUnauthorizedResponse,
} from '@nestjs/swagger';
import { ErrorResponseDto } from '@/common/error-response.dto.js';
import { AdminGuard } from '@/common/admin.guard.js';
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

  @Post(':id/api-key')
  @HttpCode(200)
  @ApiOkResponse({
    type: CreatedTenantDto,
    description: 'A new API key; the old one stops working at once',
  })
  @ApiNotFoundResponse({
    type: ErrorResponseDto,
    description: 'No such tenant',
  })
  rotateKey(@Param('id') id: string): Promise<CreatedTenantDto> {
    return this.tenants.rotateKey(id);
  }
}
