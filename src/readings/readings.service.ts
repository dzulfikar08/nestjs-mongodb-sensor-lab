import { BadRequestException, Injectable } from '@nestjs/common';
import { InjectModel } from '@nestjs/mongoose';
import { Model, Types } from 'mongoose';
import { DevicesService } from '@/devices/devices.service.js';
import { PROFILES } from '@/profiles/eep.js';
import {
  BUCKETS,
  ReadingDto,
  SeriesDto,
  SeriesPointDto,
  SeriesQueryDto,
} from './dto.js';
import { Reading } from './reading.schema.js';
import {
  ceilHour,
  floorHour,
  HOURLY,
  ReadingsRollup,
  type HourlyRow,
} from './readings-rollup.js';

const DAY_MS = 24 * 60 * 60 * 1000;
const MAX_RANGE_MS = 31 * DAY_MS;
// Longer ranges in hourly or daily buckets read readings_hourly where it can.
const ROLLUP_RANGE_MS = 2 * DAY_MS;

// One bucket's partial result, from raw readings or hourly rows. Sums, not averages,
// so parts of one bucket from both sources add up.
type Part = {
  _id: Date;
  sum: number;
  min: number | null;
  max: number | null;
  count: number;
};

// Reads for the API. Every query starts from the tenant's device, so another tenant's
// device is a 404 before any reading is touched. Writes are in ReadingsWriter.
@Injectable()
export class ReadingsService {
  constructor(
    @InjectModel(Reading.name) private readonly readings: Model<Reading>,
    private readonly devices: DevicesService,
    private readonly rollup: ReadingsRollup,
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
    const result = {
      device: device.eurid,
      field: q.field,
      from,
      to,
      bucket: q.bucket,
    };

    if (unit !== 'minute' && to.getTime() - from.getTime() > ROLLUP_RANGE_MS) {
      const points = await this.fromRollup(device, q.field, from, to, unit);
      if (points) return { ...result, points };
    }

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
      ...result,
      points: rows.map((r) => ({
        t: r._id,
        avg: r.avg === null ? null : Number(r.avg.toFixed(3)),
        min: r.min,
        max: r.max,
        count: r.count,
      })),
    };
  }

  // The whole hours that readings_hourly covers come from it, the partial hours at
  // either end and anything newer than the last rollup from the raw readings. Null
  // when the rollup has nothing for this range (off, or not run yet).
  private async fromRollup(
    device: { tenantId: Types.ObjectId; eurid: string },
    field: string,
    from: Date,
    to: Date,
    unit: 'hour' | 'day',
  ): Promise<SeriesPointDto[] | null> {
    const until = await this.rollup.rolledUntil();
    if (!until) return null;
    const start = ceilHour(from.getTime());
    const end = Math.min(floorHour(to.getTime()), until.getTime());
    if (end <= start) return null;

    const bucket = (date: string) => ({ $dateTrunc: { date, unit } });
    const value = { $toDouble: `$values.${field}` };
    const raw = (a: Date, b: Date) =>
      a < b
        ? this.readings.aggregate<Part>([
            {
              $match: {
                'meta.tenantId': device.tenantId,
                'meta.deviceId': device.eurid,
                ts: { $gte: a, $lt: b },
              },
            },
            {
              $group: {
                _id: bucket('$ts'),
                sum: { $sum: value },
                min: { $min: value },
                max: { $max: value },
                count: { $sum: { $cond: [{ $eq: [value, null] }, 0, 1] } },
              },
            },
          ])
        : Promise.resolve([]);
    const f = `$fields.${field}`;
    const parts = await Promise.all([
      raw(from, new Date(start)),
      this.readings.db
        .collection<HourlyRow>(HOURLY)
        .aggregate<Part>([
          {
            $match: {
              tenantId: device.tenantId,
              deviceId: device.eurid,
              hour: { $gte: new Date(start), $lt: new Date(end) },
            },
          },
          {
            $group: {
              _id: bucket('$hour'),
              sum: { $sum: `${f}.sum` },
              min: { $min: `${f}.min` },
              max: { $max: `${f}.max` },
              count: { $sum: `${f}.count` },
            },
          },
        ])
        .toArray(),
      raw(new Date(end), to),
    ]);

    const merged = new Map<number, Part>();
    for (const p of parts.flat()) {
      const m = merged.get(p._id.getTime());
      if (!m) merged.set(p._id.getTime(), { ...p });
      else {
        m.sum += p.sum;
        m.count += p.count;
        m.min = minOf(m.min, p.min);
        m.max = maxOf(m.max, p.max);
      }
    }
    return [...merged.values()]
      .sort((a, b) => a._id.getTime() - b._id.getTime())
      .map((p) => ({
        t: p._id,
        avg: p.count === 0 ? null : Number((p.sum / p.count).toFixed(3)),
        min: p.min,
        max: p.max,
        count: p.count,
      }));
  }
}

const minOf = (a: number | null, b: number | null) =>
  a === null ? b : b === null ? a : Math.min(a, b);
const maxOf = (a: number | null, b: number | null) =>
  a === null ? b : b === null ? a : Math.max(a, b);
