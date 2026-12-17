import { Module, ValidationPipe } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { APP_PIPE } from '@nestjs/core';
import { MongooseModule } from '@nestjs/mongoose';
import { appConfig, type AppConfig } from './config/app.config.js';
import { ingestConfig } from './config/ingest.config.js';
import { DevicesModule } from './devices/devices.module.js';
import { HealthModule } from './health/health.module.js';
import { IngestModule } from './ingest/ingest.module.js';
import { ReadingsModule } from './readings/readings.module.js';
import { TenantsModule } from './tenants/tenants.module.js';

@Module({
  imports: [
    ConfigModule.forRoot({ isGlobal: true, load: [appConfig, ingestConfig] }),
    MongooseModule.forRootAsync({
      inject: [appConfig.KEY],
      useFactory: (app: AppConfig) => ({
        uri: app.mongodbUri,
        // Fail at startup if an index (e.g. the unique radio ID) can't be built.
        waitForModelInit: true,
      }),
    }),
    HealthModule,
    TenantsModule,
    DevicesModule,
    ReadingsModule,
    IngestModule,
  ],
  providers: [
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
