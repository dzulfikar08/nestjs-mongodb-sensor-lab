import { Module } from '@nestjs/common';
import { MongooseModule } from '@nestjs/mongoose';
import { TenantsModule } from '@/tenants/tenants.module.js';
import { Alert, AlertSchema } from './alert.schema.js';
import { AnalyticsController } from './analytics.controller.js';
import { AnalyticsService } from './analytics.service.js';
import { RoomStats, RoomStatsSchema } from './room-stats.schema.js';
import { StreamResultsConsumer } from './stream-results.consumer.js';

@Module({
  imports: [
    MongooseModule.forFeature([
      { name: RoomStats.name, schema: RoomStatsSchema },
      { name: Alert.name, schema: AlertSchema },
    ]),
    TenantsModule, // ApiKeyGuard needs TenantsService
  ],
  controllers: [AnalyticsController],
  providers: [AnalyticsService, StreamResultsConsumer],
  exports: [AnalyticsService],
})
export class AnalyticsModule {}
