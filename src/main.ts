import { ConsoleLogger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import type { NestExpressApplication } from '@nestjs/platform-express';
import { SwaggerModule } from '@nestjs/swagger';
import { AppModule } from './app.module.js';
import { configureHttp } from './common/http.js';
import { appConfig, type AppConfig } from './config/app.config.js';
import { openApiConfig } from './openapi.js';

async function bootstrap() {
  const app = await NestFactory.create<NestExpressApplication>(AppModule, {
    // LOG_FORMAT is read here, before the config module exists. app.config.ts validates it.
    logger: new ConsoleLogger({ json: process.env.LOG_FORMAT === 'json' }),
    bodyParser: false, // configureHttp registers it with BODY_LIMIT
  });
  const config = app.get<AppConfig>(appConfig.KEY);
  configureHttp(app, config);
  // SIGTERM runs the shutdown hooks: the ingest flushes its buffer and closes MQTT.
  app.enableShutdownHooks();

  SwaggerModule.setup(
    'docs',
    app,
    () => SwaggerModule.createDocument(app, openApiConfig()),
    {
      jsonDocumentUrl: 'docs/openapi.json',
    },
  );

  await app.listen(config.port);
}
await bootstrap();
