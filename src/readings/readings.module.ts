import { Module } from '@nestjs/common';
import { MongooseModule } from '@nestjs/mongoose';
import { DevicesModule } from '@/devices/devices.module.js';
import { TenantsModule } from '@/tenants/tenants.module.js';
import { Reading, ReadingSchema } from './reading.schema.js';
import { ReadingsController } from './readings.controller.js';
import { ReadingsRollup } from './readings-rollup.js';
import { ReadingsService } from './readings.service.js';
import { ReadingsWriter } from './readings.writer.js';

@Module({
  imports: [
    MongooseModule.forFeature([{ name: Reading.name, schema: ReadingSchema }]),
    DevicesModule,
    TenantsModule, // ApiKeyGuard needs TenantsService
  ],
  controllers: [ReadingsController],
  providers: [ReadingsService, ReadingsWriter, ReadingsRollup],
  // The ingest writes through ReadingsWriter.
  exports: [ReadingsWriter],
})
export class ReadingsModule {}
