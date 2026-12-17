import {
  CanActivate,
  createParamDecorator,
  ExecutionContext,
  Injectable,
  UnauthorizedException,
} from '@nestjs/common';
import type { Request } from 'express';
import { TenantsService } from '../tenants/tenants.service.js';

// A request that passed ApiKeyGuard.
interface TenantRequest extends Request {
  tenantId: string;
}

// Resolves the x-api-key header to a tenant and stores its id on the request.
// Every tenant-scoped query then filters by that id: this is the tenant isolation.
@Injectable()
export class ApiKeyGuard implements CanActivate {
  constructor(private readonly tenants: TenantsService) {}

  async canActivate(ctx: ExecutionContext): Promise<boolean> {
    const req = ctx.switchToHttp().getRequest<TenantRequest>();
    const key = req.headers['x-api-key'];
    if (typeof key !== 'string' || !key)
      throw new UnauthorizedException('missing x-api-key');
    const tenantId = await this.tenants.findIdByApiKey(key);
    if (!tenantId) throw new UnauthorizedException('unknown api key');
    req.tenantId = tenantId;
    return true;
  }
}

// Use as `@TenantId() tenantId: string` in a controller method behind ApiKeyGuard.
export const TenantId = createParamDecorator(
  (_: unknown, ctx: ExecutionContext): string =>
    ctx.switchToHttp().getRequest<TenantRequest>().tenantId,
);
