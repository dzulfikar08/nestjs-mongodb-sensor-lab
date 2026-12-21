// The MQTT-to-Kafka bridge (src/bridge/mqtt-kafka-bridge.ts), a process of its own:
//   bun src/bridge.ts          (dist/bridge.js in the image)
import { ConsoleLogger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { BridgeModule } from './bridge/bridge.module.js';
import { bridgeConfig, type BridgeConfig } from './config/bridge.config.js';

async function bootstrap() {
  const app = await NestFactory.create(BridgeModule, {
    logger: new ConsoleLogger({ json: process.env.LOG_FORMAT === 'json' }),
  });
  // SIGTERM: stop reading MQTT, let the sends in flight finish, close Kafka.
  app.enableShutdownHooks();
  await app.listen(app.get<BridgeConfig>(bridgeConfig.KEY).port);
}
await bootstrap();
