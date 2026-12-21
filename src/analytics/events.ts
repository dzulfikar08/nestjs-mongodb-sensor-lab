import type { FieldStats, FlagStats } from './room-stats.schema.js';

// What the Flink job writes (flink/src/main/java/.../RoomStats.java and AlertEvent.java).

export interface RoomStatsEvent {
  id: string; // tenant|room|windowStart
  tenantId: string;
  room: string;
  windowStart: number; // epoch ms
  windowEnd: number;
  readings: number;
  devices: number;
  fields: Record<string, FieldStats>;
  flags: Record<string, FlagStats>;
}

export interface AlertEvent {
  id: string; // device|openedAt
  type: 'door-open' | 'door-closed';
  tenantId: string;
  deviceId: string;
  room: string | null;
  openedAt: number; // epoch ms
  at: number; // raised (door-open) or closed (door-closed)
}

const isObjectId = (v: unknown) =>
  typeof v === 'string' && /^[0-9a-f]{24}$/.test(v);
const isNum = (v: unknown) => typeof v === 'number' && Number.isFinite(v);
const isObj = (v: unknown): v is Record<string, unknown> =>
  typeof v === 'object' && v !== null && !Array.isArray(v);

// Null for anything that isn't a well-formed result: a bad message is skipped, not
// retried forever (it would block its partition).
export function parseRoomStats(raw: Buffer | string): RoomStatsEvent | null {
  const e = parse(raw);
  if (
    !e ||
    typeof e.id !== 'string' ||
    !isObjectId(e.tenantId) ||
    typeof e.room !== 'string' ||
    !isNum(e.windowStart) ||
    !isNum(e.windowEnd) ||
    !isNum(e.readings) ||
    !isNum(e.devices) ||
    !isObj(e.fields) ||
    !isObj(e.flags)
  )
    return null;
  return e as unknown as RoomStatsEvent;
}

export function parseAlert(raw: Buffer | string): AlertEvent | null {
  const e = parse(raw);
  if (
    !e ||
    typeof e.id !== 'string' ||
    (e.type !== 'door-open' && e.type !== 'door-closed') ||
    !isObjectId(e.tenantId) ||
    typeof e.deviceId !== 'string' ||
    !(e.room === null || typeof e.room === 'string') ||
    !isNum(e.openedAt) ||
    !isNum(e.at)
  )
    return null;
  return e as unknown as AlertEvent;
}

function parse(raw: Buffer | string): Record<string, unknown> | null {
  try {
    const v: unknown = JSON.parse(raw.toString());
    return isObj(v) ? v : null;
  } catch {
    return null;
  }
}
