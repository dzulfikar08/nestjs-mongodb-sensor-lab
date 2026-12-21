import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { bridgeConfig } from '@/config/bridge.config.js';
import { kafkaConfig } from '@/config/kafka.config.js';
import { BridgeController } from './bridge.controller.js';
import { MqttKafkaBridge } from './mqtt-kafka-bridge.js';

// The bridge alone: no MongoDB, no API.
@Module({
  imports: [
    ConfigModule.forRoot({ isGlobal: true, load: [bridgeConfig, kafkaConfig] }),
  ],
  controllers: [BridgeController],
  providers: [MqttKafkaBridge],
})
export class BridgeModule {}
