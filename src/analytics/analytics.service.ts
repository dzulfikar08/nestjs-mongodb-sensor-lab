import { BadRequestException, Injectable } from '@nestjs/common';
import { InjectModel } from '@nestjs/mongoose';
import { Model, Types } from 'mongoose';
import { Alert } from './alert.schema.js';
import {
  AlertDto,
  AlertsQueryDto,
  RoomStatsDto,
  RoomStatsQueryDto,
} from './dto.js';
import { RoomStats } from './room-stats.schema.js';
import type { AlertEvent, RoomStatsEvent } from './events.js';

const DAY_MS = 24 * 60 * 60 * 1000;
const MAX_RANGE_MS = 31 * DAY_MS;

// Reads and writes what the Flink job computes. Writes are upserts by the job's own
// ids, so its at-least-once output (and our redeliveries) store each result once.
@Injectable()
export class AnalyticsService {
  constructor(
    @InjectModel(RoomStats.name) private readonly stats: Model<RoomStats>,
    @InjectModel(Alert.name) private readonly alerts: Model<Alert>,
  ) {}

  async saveRoomStats(e: RoomStatsEvent) {
    await this.stats.replaceOne(
      { _id: e.id },
      {
        tenantId: new Types.ObjectId(e.tenantId),
        room: e.room,
        windowStart: new Date(e.windowStart),
        windowEnd: new Date(e.windowEnd),
        readings: e.readings,
        devices: e.devices,
        fields: e.fields,
        flags: e.flags,
      },
      { upsert: true },
    );
  }

  // door-open: raised; door-closed: the same alert ends. One device's events share a
  // partition, so they arrive in order.
  async saveAlert(e: AlertEvent) {
    const base = {
      tenantId: new Types.ObjectId(e.tenantId),
      deviceId: e.deviceId,
      room: e.room,
      kind: 'door-open-too-long',
      openedAt: new Date(e.openedAt),
    };
    await this.alerts.updateOne(
      { _id: e.id },
      e.type === 'door-open'
        ? { $set: { ...base, raisedAt: new Date(e.at) } }
        : { $set: { closedAt: new Date(e.at) }, $setOnInsert: base },
      { upsert: true },
    );
  }

  async roomStats(
    tenantId: string,
    q: RoomStatsQueryDto,
  ): Promise<RoomStatsDto[]> {
    const to = q.to ?? new Date();
    const from = q.from ?? new Date(to.getTime() - DAY_MS);
    if (from >= to) throw new BadRequestException('from must be before to');
    if (to.getTime() - from.getTime() > MAX_RANGE_MS)
      throw new BadRequestException('range must be 31 days or less');
    const docs = await this.stats
      .find({
        tenantId: new Types.ObjectId(tenantId),
        ...(q.room ? { room: q.room } : {}),
        windowStart: { $gte: from, $lt: to },
      })
      .sort({ windowStart: -1, room: 1 })
      .limit(q.limit)
      .lean();
    return docs.map((d) => ({
      room: d.room,
      windowStart: d.windowStart,
      windowEnd: d.windowEnd,
      readings: d.readings,
      devices: d.devices,
      fields: d.fields,
      flags: d.flags,
    }));
  }

  async listAlerts(tenantId: string, q: AlertsQueryDto): Promise<AlertDto[]> {
    const docs = await this.alerts
      .find({
        tenantId: new Types.ObjectId(tenantId),
        ...(q.state === 'open' ? { closedAt: null } : {}),
      })
      .sort({ openedAt: -1 })
      .limit(q.limit)
      .lean();
    return docs.map((d) => ({
      kind: d.kind,
      deviceId: d.deviceId,
      room: d.room,
      openedAt: d.openedAt,
      raisedAt: d.raisedAt,
      closedAt: d.closedAt ?? null,
    }));
  }
}
