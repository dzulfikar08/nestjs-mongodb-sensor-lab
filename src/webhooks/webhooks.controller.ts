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
  ApiCreatedResponse,
  ApiNoContentResponse,
  ApiNotFoundResponse,
  ApiOkResponse,
  ApiSecurity,
  ApiTags,
  ApiUnauthorizedResponse,
} from '@nestjs/swagger';
import { ApiKeyGuard, TenantId } from '@/common/api-key.guard.js';
import { ErrorResponseDto } from '@/common/error-response.dto.js';
import { ListQueryDto } from '@/devices/dto.js';
import {
  CreatedWebhookDto,
  CreateWebhookDto,
  WebhookDeliveryDto,
  WebhookDto,
} from './dto.js';
import { WebhooksService } from './webhooks.service.js';

@ApiTags('webhooks')
@ApiSecurity('api-key')
@ApiUnauthorizedResponse({
  type: ErrorResponseDto,
  description: 'Missing or unknown x-api-key',
})
@UseGuards(ApiKeyGuard)
@Controller('webhooks')
export class WebhooksController {
  constructor(private readonly webhooks: WebhooksService) {}

  @Post()
  @ApiCreatedResponse({
    type: CreatedWebhookDto,
    description: 'The signing secret is in this response only',
  })
  @ApiBadRequestResponse({
    type: ErrorResponseDto,
    description:
      'Invalid body, not https, a field the device does not have, or 20 webhooks already',
  })
  @ApiNotFoundResponse({
    type: ErrorResponseDto,
    description: 'deviceId is not one of this tenant’s devices',
  })
  async create(
    @TenantId() tenantId: string,
    @Body() dto: CreateWebhookDto,
  ): Promise<CreatedWebhookDto> {
    return CreatedWebhookDto.withSecret(
      await this.webhooks.create(tenantId, dto),
    );
  }

  @Get()
  @ApiOkResponse({ type: [WebhookDto], description: 'Newest first' })
  @ApiBadRequestResponse({
    type: ErrorResponseDto,
    description: 'Invalid limit or offset',
  })
  async list(
    @TenantId() tenantId: string,
    @Query() page: ListQueryDto,
  ): Promise<WebhookDto[]> {
    return (await this.webhooks.list(tenantId, page)).map((w) =>
      WebhookDto.from(w),
    );
  }

  @Delete(':id')
  @HttpCode(204)
  @ApiNoContentResponse({
    description: 'Deleted; pending deliveries are dropped',
  })
  @ApiNotFoundResponse({
    type: ErrorResponseDto,
    description: 'No such webhook',
  })
  remove(@TenantId() tenantId: string, @Param('id') id: string): Promise<void> {
    return this.webhooks.remove(tenantId, id);
  }

  @Get(':id/deliveries')
  @ApiOkResponse({
    type: [WebhookDeliveryDto],
    description: 'Newest first, kept for 7 days',
  })
  @ApiBadRequestResponse({
    type: ErrorResponseDto,
    description: 'Invalid limit or offset',
  })
  @ApiNotFoundResponse({
    type: ErrorResponseDto,
    description: 'No such webhook',
  })
  async deliveries(
    @TenantId() tenantId: string,
    @Param('id') id: string,
    @Query() page: ListQueryDto,
  ): Promise<WebhookDeliveryDto[]> {
    return (await this.webhooks.listDeliveries(tenantId, id, page)).map((d) =>
      WebhookDeliveryDto.from(d),
    );
  }
}
