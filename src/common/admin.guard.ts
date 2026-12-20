import {
  CanActivate,
  ExecutionContext,
  Inject,
  Injectable,
  UnauthorizedException,
} from '@nestjs/common';
import { timingSafeEqual } from 'node:crypto';
import type { Request } from 'express';
import { appConfig, type AppConfig } from '../config/app.config.js';

// Protects platform-operator endpoints (creating tenants, ingest stats) with a shared token.
@Injectable()
export class AdminGuard implements CanActivate {
  constructor(@Inject(appConfig.KEY) private readonly app: AppConfig) {}

  canActivate(ctx: ExecutionContext): boolean {
    const given = ctx.switchToHttp().getRequest<Request>().headers[
      'x-admin-token'
    ];
    if (typeof given !== 'string')
      throw new UnauthorizedException('missing x-admin-token');
    const a = Buffer.from(given);
    const b = Buffer.from(this.app.adminToken);
    // Compare in constant time, so the response time doesn't leak how much matched.
    if (a.length !== b.length || !timingSafeEqual(a, b))
      throw new UnauthorizedException('invalid x-admin-token');
    return true;
  }
}
