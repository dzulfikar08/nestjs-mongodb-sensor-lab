import { describe, expect, it } from 'bun:test';
import { Types } from 'mongoose';
import { dedupeKey } from '@/readings/readings.writer.js';
import { gatewayOf } from './kafka-consumer.js';
import { chunks, toEvent } from './readings-publisher.js';

describe('readings topic', () => {
  const tenantId = new Types.ObjectId();
  const reading = {
    ts: new Date('2026-12-21T10:00:00.500Z'),
    meta: { tenantId, deviceId: '0581A3F2', eep: 'A5-02-05' },
    values: { temperatureC: 14.9 },
    rssi: -61,
    gatewayId: 'gw-1',
  };

  it("carries MongoDB's dedupe key, so Flink drops the same copies", () => {
    const e = toEvent(reading, 'Lab', 1000);
    expect(e.id).toBe(dedupeKey(reading, 1000));
    // Another gateway's copy in the same slot shares it.
    const copy = { ...reading, ts: new Date('2026-12-21T10:00:00.900Z') };
    expect(toEvent(copy, 'Lab', 1000).id).toBe(e.id);
    expect(e).toMatchObject({
      tenantId: tenantId.toString(),
      deviceId: '0581A3F2',
      room: 'Lab',
      ts: reading.ts.getTime(),
      values: { temperatureC: 14.9 },
    });
  });

  it('has a null room for a device without a location', () => {
    expect(toEvent(reading, undefined, 1000).room).toBeNull();
  });

  it("reads the gateway from the bridge's header", () => {
    expect(gatewayOf({ headers: new Map([['gateway', 'gw-2']]) })).toBe('gw-2');
    expect(gatewayOf({ headers: new Map() })).toBe('unknown');
  });

  it('splits a batch into requests under the size limit, in order', () => {
    const m = (n: number) => ({ value: Buffer.alloc(n), n });
    const parts = chunks([m(300), m(300), m(300), m(900), m(100)], 700);
    expect(parts.map((p) => p.map((x) => x.n))).toEqual([
      [300, 300],
      [300],
      [900], // bigger than the limit alone: sent alone, Kafka decides
      [100],
    ]);
    expect(chunks([], 700)).toEqual([]);
  });
});
