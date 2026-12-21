import { Injectable, NotFoundException } from '@nestjs/common';
import { InjectModel } from '@nestjs/mongoose';
import { isValidObjectId, Model } from 'mongoose';
import { createHash, randomBytes } from 'node:crypto';
import { CreatedTenantDto } from './dto.js';
import { Tenant } from './tenant.schema.js';

// 192 random bits. A fast hash (SHA-256) is enough for a key this long: there is
// nothing to guess, unlike a password, so a slow hash would only cost each request.
const newKey = () => `sg_${randomBytes(24).toString('base64url')}`;

export const hashKey = (key: string) =>
  createHash('sha256').update(key).digest('hex');

@Injectable()
export class TenantsService {
  constructor(
    @InjectModel(Tenant.name) private readonly tenants: Model<Tenant>,
  ) {}

  async create(name: string): Promise<CreatedTenantDto> {
    const apiKey = newKey();
    const tenant = await this.tenants.create({
      name,
      apiKeyHash: hashKey(apiKey),
    });
    return { id: String(tenant._id), name: tenant.name, apiKey };
  }

  // A new key for a tenant whose key leaked or is due for rotation. The old key stops
  // working at once: only one hash is stored, and every request looks it up.
  async rotateKey(id: string): Promise<CreatedTenantDto> {
    const apiKey = newKey();
    const tenant = isValidObjectId(id)
      ? await this.tenants
          .findByIdAndUpdate(
            id,
            { $set: { apiKeyHash: hashKey(apiKey) } },
            { returnDocument: 'after' },
          )
          .lean()
      : null;
    if (!tenant) throw new NotFoundException(`tenant ${id} not found`);
    return { id: String(tenant._id), name: tenant.name, apiKey };
  }

  async findIdByApiKey(apiKey: string): Promise<string | null> {
    const tenant = await this.tenants
      .findOne({ apiKeyHash: hashKey(apiKey) }, { _id: 1 })
      .lean();
    return tenant ? String(tenant._id) : null;
  }
}
