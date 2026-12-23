import { Module } from '@nestjs/common';
import { MongooseModule } from '@nestjs/mongoose';
import { DevicesModule } from '@/devices/devices.module.js';
import { TenantsModule } from '@/tenants/tenants.module.js';
import { WebhookSender } from './webhook-sender.js';
import {
  Webhook,
  WebhookDelivery,
  WebhookDeliverySchema,
  WebhookSchema,
  WebhookState,
  WebhookStateSchema,
} from './webhook.schema.js';
import { WebhooksController } from './webhooks.controller.js';
import { WebhooksService } from './webhooks.service.js';

@Module({
  imports: [
    MongooseModule.forFeature([
      { name: Webhook.name, schema: WebhookSchema },
      { name: WebhookState.name, schema: WebhookStateSchema },
      { name: WebhookDelivery.name, schema: WebhookDeliverySchema },
    ]),
    DevicesModule,
    TenantsModule, // for ApiKeyGuard
  ],
  controllers: [WebhooksController],
  providers: [WebhooksService, WebhookSender],
  exports: [WebhooksService],
})
export class WebhooksModule {}
