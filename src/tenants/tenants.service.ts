import { Injectable } from '@nestjs/common';
import { InjectModel } from '@nestjs/mongoose';
import { Model } from 'mongoose';
import { createHash, randomBytes } from 'node:crypto';
import { CreatedTenantDto } from './dto.js';
import { Tenant } from './tenant.schema.js';

export const hashKey = (key: string) =>
  createHash('sha256').update(key).digest('hex');

@Injectable()
export class TenantsService {
  constructor(
    @InjectModel(Tenant.name) private readonly tenants: Model<Tenant>,
  ) {}

  async create(name: string): Promise<CreatedTenantDto> {
    const apiKey = `sg_${randomBytes(24).toString('base64url')}`;
    const tenant = await this.tenants.create({
      name,
      apiKeyHash: hashKey(apiKey),
    });
    return { id: String(tenant._id), name: tenant.name, apiKey };
  }

  async findIdByApiKey(apiKey: string): Promise<string | null> {
    const tenant = await this.tenants
      .findOne({ apiKeyHash: hashKey(apiKey) }, { _id: 1 })
      .lean();
    return tenant ? String(tenant._id) : null;
  }
}
