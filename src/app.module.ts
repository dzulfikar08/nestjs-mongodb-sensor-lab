import { Module, ValidationPipe } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { APP_GUARD, APP_PIPE } from '@nestjs/core';
import { MongooseModule } from '@nestjs/mongoose';
import { ThrottlerModule } from '@nestjs/throttler';
import { RateLimitGuard } from './common/rate-limit.guard.js';
import { appConfig, type AppConfig } from './config/app.config.js';
import { ingestConfig } from './config/ingest.config.js';
import { kafkaConfig } from './config/kafka.config.js';
import { AnalyticsModule } from './analytics/analytics.module.js';
import { DevicesModule } from './devices/devices.module.js';
import { HealthModule } from './health/health.module.js';
import { IngestModule } from './ingest/ingest.module.js';
import { ReadingsModule } from './readings/readings.module.js';
import { TenantsModule } from './tenants/tenants.module.js';

@Module({
  imports: [
    ConfigModule.forRoot({
      isGlobal: true,
      load: [appConfig, ingestConfig, kafkaConfig],
    }),
    MongooseModule.forRootAsync({
      inject: [appConfig.KEY],
      useFactory: (app: AppConfig) => ({
        uri: app.mongodbUri,
        // Fail at startup if an index (e.g. the unique radio ID) can't be built.
        waitForModelInit: true,
      }),
    }),
    // Per client IP, in each pod's memory: with N API pods a client gets up to N times
    // the limit. Enough against brute-forcing keys and runaway scripts; a shared limit
    // across pods would need a Redis store.
    ThrottlerModule.forRootAsync({
      inject: [appConfig.KEY],
      useFactory: (app: AppConfig) => ({
        throttlers: [{ ttl: 60_000, limit: app.rateLimitPerMin }],
        skipIf: () => app.rateLimitPerMin === 0,
      }),
    }),
    HealthModule,
    TenantsModule,
    DevicesModule,
    ReadingsModule,
    IngestModule,
    AnalyticsModule,
  ],
  providers: [
    // Before the controllers' own guards, so bad API keys count against the limit too.
    { provide: APP_GUARD, useClass: RateLimitGuard },
    // Validates and converts every @Body/@Query DTO; unknown fields are rejected.
    // A provider rather than app.useGlobalPipes(), so tests get it too.
    {
      provide: APP_PIPE,
      useValue: new ValidationPipe({
        whitelist: true,
        forbidNonWhitelisted: true,
        transform: true,
      }),
    },
  ],
})
export class AppModule {}
