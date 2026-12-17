import { NestFactory } from '@nestjs/core';
import { DocumentBuilder, SwaggerModule } from '@nestjs/swagger';
import { AppModule } from './app.module.js';
import { appConfig, type AppConfig } from './config/app.config.js';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  // SIGTERM runs the shutdown hooks: the ingest flushes its buffer and closes MQTT.
  app.enableShutdownHooks();

  const doc = new DocumentBuilder()
    .setTitle('sensorgrid')
    .setDescription(
      'Learning lab: a multi-tenant sensor platform (MQTT ingest, MongoDB time series)',
    )
    .addApiKey({ type: 'apiKey', name: 'x-api-key', in: 'header' }, 'api-key')
    .build();
  SwaggerModule.setup(
    'docs',
    app,
    () => SwaggerModule.createDocument(app, doc),
    {
      jsonDocumentUrl: 'docs/openapi.json',
    },
  );

  await app.listen(app.get<AppConfig>(appConfig.KEY).port);
}
await bootstrap();
