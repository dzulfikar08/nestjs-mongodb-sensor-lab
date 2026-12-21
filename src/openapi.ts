import { DocumentBuilder } from '@nestjs/swagger';
import { ErrorResponseDto } from './common/error-response.dto.js';

// The OpenAPI document's settings, shared by main.ts and the e2e test.
export const openApiConfig = () =>
  new DocumentBuilder()
    .setTitle('sensorgrid')
    .setDescription(
      'Learning lab: a multi-tenant sensor platform (MQTT ingest, MongoDB time series)',
    )
    .addApiKey({ type: 'apiKey', name: 'x-api-key', in: 'header' }, 'api-key')
    // Any route can be rate limited (RATE_LIMIT_PER_MIN), except the health probes.
    .addGlobalResponse({
      status: 429,
      type: ErrorResponseDto,
      description: 'Rate limit reached; see the Retry-After header',
    })
    .build();
