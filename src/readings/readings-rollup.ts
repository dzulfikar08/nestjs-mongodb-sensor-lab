import {
  Inject,
  Injectable,
  Logger,
  OnApplicationBootstrap,
  OnModuleInit,
} from '@nestjs/common';
import { InjectModel } from '@nestjs/mongoose';
import { SchedulerRegistry } from '@nestjs/schedule';
import { Model, mongo, Types } from 'mongoose';
import { randomUUID } from 'node:crypto';
import { rollupConfig, type RollupConfig } from '@/config/rollup.config.js';
import { errorDetail } from '@/common/errors.js';
import { Reading } from './reading.schema.js';

export const HOURLY = 'readings_hourly';
const STATE = 'rollups';
const HOUR_MS = 60 * 60 * 1000;
const DAY_MS = 24 * HOUR_MS;
// The first run fills the rollup from everything the readings still hold (30 days).
const BACKFILL_MS = 31 * DAY_MS;
// A run holds the lease this long; one that dies leaves it to expire.
const LEASE_MS = 10 * 60 * 1000;
// Hourly rows outlive the raw readings (30 days): a year of history at 1/3600 the size.
const HOURLY_TTL_S = 366 * 24 * 60 * 60;
const DUPLICATE_KEY = 11000;

export const floorHour = (t: number) => Math.floor(t / HOUR_MS) * HOUR_MS;
export const ceilHour = (t: number) => Math.ceil(t / HOUR_MS) * HOUR_MS;

// One row per device and hour. Per field the sum, not the average, so hours combine
// into days exactly: avg = sum of sums / sum of counts.
export interface HourlyRow {
  tenantId: Types.ObjectId;
  deviceId: string;
  hour: Date;
  fields: Record<
    string,
    { sum: number; min: number; max: number; count: number }
  >;
}

interface RollupState {
  _id: string;
  until?: Date; // every hour before this is rolled up
  lockedUntil?: Date | null;
  owner?: string;
}

// Fills readings_hourly from the raw readings with $merge, on a schedule (ROLLUP_MS).
// Every run recomputes whole hours and replaces their rows, so running twice, or
// recomputing an hour that got late readings, gives the same rows. A lease in the
// `rollups` collection keeps several API pods from doing the same work at once. Not
// @nestjs/locks: it ships no MongoDB store, and nothing here needs its renewals or
// fencing tokens, since a second run at the same time only repeats the same writes.
@Injectable()
export class ReadingsRollup implements OnModuleInit, OnApplicationBootstrap {
  private readonly log = new Logger(ReadingsRollup.name);
  private readonly owner = randomUUID();
  private running?: Promise<unknown>;

  constructor(
    @InjectModel(Reading.name) private readonly readings: Model<Reading>,
    @Inject(rollupConfig.KEY) private readonly config: RollupConfig,
    private readonly scheduler: SchedulerRegistry,
  ) {}

  private get hourly() {
    return this.readings.db.collection<HourlyRow>(HOURLY);
  }

  private get state() {
    return this.readings.db.collection<RollupState>(STATE);
  }

  // Even with the schedule off, so a run started by hand (or a test) can $merge.
  async onModuleInit() {
    // $merge's `on` fields need a unique index; it also serves `series`.
    await this.hourly.createIndex(
      { tenantId: 1, deviceId: 1, hour: 1 },
      { unique: true },
    );
    await this.hourly.createIndex(
      { hour: 1 },
      { expireAfterSeconds: HOURLY_TTL_S },
    );
  }

  onApplicationBootstrap() {
    if (this.config.everyMs === 0) return;
    const tick = () => {
      this.running ??= this.run()
        .catch((err) => this.log.error(`rollup failed: ${errorDetail(err)}`))
        .finally(() => (this.running = undefined));
    };
    this.scheduler.addInterval(
      'readings-rollup',
      setInterval(tick, this.config.everyMs),
    );
    tick();
  }

  // Every hour before this is in readings_hourly; undefined before the first run.
  async rolledUntil(): Promise<Date | undefined> {
    return (await this.state.findOne({ _id: HOURLY }))?.until;
  }

  // One run: the hours from the last run's end, less ROLLUP_LATE_HOURS, to the last
  // complete hour. Null if another pod holds the lease.
  async run(now = Date.now()): Promise<{ from: Date; until: Date } | null> {
    if (!(await this.lease(now))) return null;
    try {
      const done = await this.rolledUntil();
      const until = floorHour(now);
      const from = done
        ? done.getTime() - this.config.lateHours * HOUR_MS
        : floorHour(now - BACKFILL_MS);
      // A day per aggregation, so the backfill doesn't build a month in one go.
      for (let t = from; t < until; t += DAY_MS)
        await this.rollup(new Date(t), new Date(Math.min(t + DAY_MS, until)));
      await this.state.updateOne(
        { _id: HOURLY, owner: this.owner },
        { $set: { until: new Date(until) } },
      );
      return { from: new Date(from), until: new Date(until) };
    } finally {
      await this.state.updateOne(
        { _id: HOURLY, owner: this.owner },
        { $set: { lockedUntil: null } },
      );
    }
  }

  // Takes the lease if it is free or has expired. Two pods racing to create the state
  // document: the loser's upsert hits the _id and gets a duplicate key error.
  private async lease(now: number): Promise<boolean> {
    try {
      await this.state.updateOne(
        {
          _id: HOURLY,
          $or: [{ lockedUntil: null }, { lockedUntil: { $lt: new Date(now) } }],
        },
        {
          $set: { lockedUntil: new Date(now + LEASE_MS), owner: this.owner },
        },
        { upsert: true },
      );
      return true;
    } catch (err) {
      if (err instanceof mongo.MongoServerError && err.code === DUPLICATE_KEY)
        return false;
      throw err;
    }
  }

  // Readings in [from, to) to one row per device and hour, replacing the rows there.
  private async rollup(from: Date, to: Date) {
    await this.readings.aggregate([
      { $match: { ts: { $gte: from, $lt: to } } },
      {
        $project: {
          _id: 0,
          tenantId: '$meta.tenantId',
          deviceId: '$meta.deviceId',
          hour: { $dateTrunc: { date: '$ts', unit: 'hour' } },
          values: { $objectToArray: '$values' },
        },
      },
      { $unwind: '$values' },
      {
        $group: {
          _id: {
            tenantId: '$tenantId',
            deviceId: '$deviceId',
            hour: '$hour',
            field: '$values.k',
          },
          // Booleans count as 1 and 0, so their average is the share of true.
          sum: { $sum: { $toDouble: '$values.v' } },
          min: { $min: { $toDouble: '$values.v' } },
          max: { $max: { $toDouble: '$values.v' } },
          count: { $sum: 1 },
        },
      },
      {
        $group: {
          _id: {
            tenantId: '$_id.tenantId',
            deviceId: '$_id.deviceId',
            hour: '$_id.hour',
          },
          fields: {
            $push: {
              k: '$_id.field',
              v: { sum: '$sum', min: '$min', max: '$max', count: '$count' },
            },
          },
        },
      },
      {
        $project: {
          _id: 0,
          tenantId: '$_id.tenantId',
          deviceId: '$_id.deviceId',
          hour: '$_id.hour',
          fields: { $arrayToObject: '$fields' },
        },
      },
      {
        $merge: {
          into: HOURLY,
          on: ['tenantId', 'deviceId', 'hour'],
          whenMatched: 'replace',
          whenNotMatched: 'insert',
        },
      },
    ]);
  }
}
