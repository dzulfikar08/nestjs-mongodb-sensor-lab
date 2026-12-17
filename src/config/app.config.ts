import { registerAs } from '@nestjs/config';
import { int, required } from './env.js';

export const appConfig = registerAs('app', () => ({
  port: int(process.env, 'PORT', 3000, 1),
  mongodbUri: required(process.env, 'MONGODB_URI'),
  // Shared token for operator endpoints (creating tenants, ingest stats).
  adminToken: required(process.env, 'ADMIN_TOKEN'),
}));

export type AppConfig = ReturnType<typeof appConfig>;
