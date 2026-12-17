import { BadRequestException, Injectable } from '@nestjs/common';
import { InjectModel } from '@nestjs/mongoose';
import { Model } from 'mongoose';
import { DevicesService } from '../devices/devices.service.js';
import { PROFILES } from '../profiles/eep.js';
import { BUCKETS, ReadingDto, SeriesDto, SeriesQueryDto } from './dto.js';
import { Reading } from './reading.schema.js';

const DAY_MS = 24 * 60 * 60 * 1000;
const MAX_RANGE_MS = 31 * DAY_MS;

// Reads for the API. Every query starts from the tenant's device, so another tenant's
// device is a 404 before any reading is touched. Writes are in ReadingsWriter.
@Injectable()
export class ReadingsService {
  constructor(
    @InjectModel(Reading.name) private readonly readings: Model<Reading>,
    private readonly devices: DevicesService,
  ) {}

  async latest(
    tenantId: string,
    eurid: string,
    limit: number,
  ): Promise<ReadingDto[]> {
    const device = await this.devices.get(tenantId, eurid);
    return this.readings
      .find(
        { 'meta.tenantId': device.tenantId, 'meta.deviceId': device.eurid },
        { _id: 0, ts: 1, values: 1, rssi: 1, gatewayId: 1 },
      )
      .sort({ ts: -1 })
      .limit(limit)
      .lean<ReadingDto[]>();
  }

  async series(
    tenantId: string,
    eurid: string,
    q: SeriesQueryDto,
  ): Promise<SeriesDto> {
    const device = await this.devices.get(tenantId, eurid);
    // Only fields the profile defines: the name goes into an aggregation path,
    // so user input never reaches it unchecked.
    const fields = PROFILES[device.eep].fields;
    if (!fields.includes(q.field)) {
      throw new BadRequestException(
        `field must be one of ${fields.join(', ')} for ${device.eep}`,
      );
    }
    const to = q.to ?? new Date();
    const from = q.from ?? new Date(to.getTime() - DAY_MS);
    if (from >= to) throw new BadRequestException('from must be before to');
    if (to.getTime() - from.getTime() > MAX_RANGE_MS)
      throw new BadRequestException('range is at most 31 days');
    const { unit, binSize } = BUCKETS[q.bucket];
    const value = { $toDouble: `$values.${q.field}` };

    const rows = await this.readings.aggregate<{
      _id: Date;
      avg: number | null;
      min: number | null;
      max: number | null;
      count: number;
    }>([
      {
        $match: {
          'meta.tenantId': device.tenantId,
          'meta.deviceId': device.eurid,
          ts: { $gte: from, $lt: to },
        },
      },
      {
        $group: {
          _id: { $dateTrunc: { date: '$ts', unit, binSize } },
          avg: { $avg: value },
          min: { $min: value },
          max: { $max: value },
          count: { $sum: 1 },
        },
      },
      { $sort: { _id: 1 } },
    ]);

    return {
      device: device.eurid,
      field: q.field,
      from,
      to,
      bucket: q.bucket,
      points: rows.map((r) => ({
        t: r._id,
        avg: r.avg === null ? null : Number(r.avg.toFixed(3)),
        min: r.min,
        max: r.max,
        count: r.count,
      })),
    };
  }
}
