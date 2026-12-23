import { Module } from '@nestjs/common';
import { DevicesModule } from '@/devices/devices.module.js';
import { ReadingsModule } from '@/readings/readings.module.js';
import { WebhooksModule } from '@/webhooks/webhooks.module.js';
import { AmqpConsumer } from './amqp-consumer.js';
import { IngestController } from './ingest.controller.js';
import { KafkaConsumer } from './kafka-consumer.js';
import { MqttListener } from './mqtt-listener.js';
import { ReadingsPublisher } from './readings-publisher.js';
import { TelegramProcessor } from './telegram-processor.js';

@Module({
  imports: [DevicesModule, ReadingsModule, WebhooksModule],
  controllers: [IngestController],
  providers: [
    TelegramProcessor,
    ReadingsPublisher,
    MqttListener,
    AmqpConsumer,
    KafkaConsumer,
  ],
})
export class IngestModule {}
