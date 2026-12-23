import { describe, expect, it } from 'bun:test';
import { parseAlert, parseRoomStats } from './events.js';

const tenantId = '6b28881c49225d5fa7e751a7';

describe('stream result parsing', () => {
  it('accepts what the Flink job writes', () => {
    const stats = {
      id: `${tenantId}|Floor 1|0`,
      tenantId,
      room: 'Floor 1',
      windowStart: 0,
      windowEnd: 300_000,
      readings: 3,
      devices: 2,
      fields: { temperatureC: { avg: 21, min: 20, max: 22, count: 3 } },
      flags: {},
    };
    expect(parseRoomStats(stats)).toEqual(stats);
    const alert = {
      id: 'D1|0',
      type: 'door-open' as const,
      tenantId,
      deviceId: 'D1',
      room: null,
      openedAt: 0,
      at: 600_000,
    };
    expect(parseAlert(alert)).toEqual(alert);
  });

  it('skips anything else instead of throwing', () => {
    expect(parseRoomStats(null)).toBeNull();
    expect(parseRoomStats('text')).toBeNull();
    expect(parseRoomStats([])).toBeNull();
    expect(parseRoomStats({ id: 'x', tenantId })).toBeNull();
    // A tenant id that isn't an ObjectId would throw in the upsert.
    expect(
      parseAlert({
        id: 'D1|0',
        type: 'door-open',
        tenantId: 'nope',
        deviceId: 'D1',
        room: null,
        openedAt: 0,
        at: 1,
      }),
    ).toBeNull();
    expect(
      parseAlert({
        id: 'D1|0',
        type: 'something-else',
        tenantId,
        deviceId: 'D1',
        room: null,
        openedAt: 0,
        at: 1,
      }),
    ).toBeNull();
  });
});
