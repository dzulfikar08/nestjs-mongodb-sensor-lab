import { registerAs } from '@nestjs/config';
import { flag, int } from './env.js';

// Threshold webhooks (src/webhooks/).
export const webhooksConfig = registerAs('webhooks', () => ({
  // This process sends due deliveries. k8s turns it off on the API pods: only the
  // ingest pods, which create deliveries, have a network policy that lets them out.
  send: flag(process.env, 'WEBHOOKS_SEND', true),
  // How often to look for due deliveries (retries, and other pods' leftovers). A new
  // delivery is sent at once by the pod that created it.
  pollMs: int(process.env, 'WEBHOOKS_POLL_MS', 5000, 100),
  // How often each process rereads the tenants' webhooks. A new or deleted webhook
  // takes effect on its own pod at once, on the others within this.
  refreshMs: int(process.env, 'WEBHOOKS_REFRESH_MS', 10_000, 100),
  // Retries: base * 2^(attempt-1), with jitter, at most an hour apart.
  retryBaseMs: int(process.env, 'WEBHOOKS_RETRY_BASE_MS', 10_000, 1),
  // Attempts before a delivery is given up: 30 with a 10 s base span about 20 hours.
  maxAttempts: int(process.env, 'WEBHOOKS_MAX_ATTEMPTS', 30, 1),
  timeoutMs: int(process.env, 'WEBHOOKS_TIMEOUT_MS', 10_000, 100),
  // Development and tests only: http:// URLs, and loopback or private addresses.
  // Link-local and cloud metadata addresses stay blocked either way.
  allowHttp: flag(process.env, 'WEBHOOKS_ALLOW_HTTP', false),
  allowPrivate: flag(process.env, 'WEBHOOKS_ALLOW_PRIVATE', false),
}));

export type WebhooksConfig = ReturnType<typeof webhooksConfig>;
