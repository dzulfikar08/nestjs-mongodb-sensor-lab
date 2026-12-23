import { Module } from '@nestjs/common';
import { MongooseModule } from '@nestjs/mongoose';
import { TenantsModule } from '@/tenants/tenants.module.js';
import { DeviceEventsRelay } from './device-events.js';
import { Device, DeviceSchema } from './device.schema.js';
import { DevicesController } from './devices.controller.js';
import { DevicesService } from './devices.service.js';
import {
  DiscoveredDevice,
  DiscoveredDeviceSchema,
} from './discovered-device.schema.js';
import { DiscoveredDevicesService } from './discovered-devices.service.js';

@Module({
  imports: [
    MongooseModule.forFeature([
      { name: Device.name, schema: DeviceSchema },
      { name: DiscoveredDevice.name, schema: DiscoveredDeviceSchema },
    ]),
    TenantsModule,
  ], // TenantsModule: for ApiKeyGuard
  controllers: [DevicesController],
  providers: [DevicesService, DiscoveredDevicesService, DeviceEventsRelay],
  exports: [DevicesService, DiscoveredDevicesService],
})
export class DevicesModule {}
