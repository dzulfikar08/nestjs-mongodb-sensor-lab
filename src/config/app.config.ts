import { registerAs } from '@nestjs/config';
import { flag, int, oneOf, optional, required } from './env.js';

export const appConfig = registerAs('app', () => {
  // Through optional(), not process.env.NODE_ENV: bun build replaces that expression
  // with "production" in dist/, which would apply this check to the benchmarks too.
  const production = optional(process.env, 'NODE_ENV') === 'production';
  const adminToken = required(process.env, 'ADMIN_TOKEN');
  // The image sets NODE_ENV=production, so a deployment can't start with "change-me".
  if (production && adminToken.length < 32)
    throw new Error('ADMIN_TOKEN must be at least 32 characters in production');
  return {
    port: int(process.env, 'PORT', 3000, 1),
    mongodbUri: required(process.env, 'MONGODB_URI'),
    // Shared token for operator endpoints (creating tenants, ingest stats).
    adminToken,
    // Requests per minute per client IP; 0 turns rate limiting off. Off by default, so
    // the benchmarks (which poll /ingest/stats) run as they were measured; k8s sets it.
    rateLimitPerMin: int(process.env, 'RATE_LIMIT_PER_MIN', 0),
    // Behind an Ingress or load balancer, take the client IP from X-Forwarded-For:
    // the number of proxies in front (Express "trust proxy"). 0: use the socket's IP.
    trustProxyHops: int(process.env, 'TRUST_PROXY_HOPS', 0),
    // json: one JSON object per line, for a log collector. text: Nest's coloured lines.
    logFormat: oneOf(process.env, 'LOG_FORMAT', ['text', 'json'], 'text'),
    // One line per HTTP request (method, path, status, ms, request id).
    accessLog: flag(process.env, 'ACCESS_LOG', false),
    // Largest JSON body accepted. The API's bodies are a few hundred bytes.
    bodyLimit: optional(process.env, 'BODY_LIMIT') ?? '16kb',
  };
});

export type AppConfig = ReturnType<typeof appConfig>;
