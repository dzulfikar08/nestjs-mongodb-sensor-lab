import { describe, expect, it } from 'bun:test';
import { decodeTelegram } from '@/profiles/eep.js';
import { parseTelegram } from '@/ingest/telegram.js';
import {
  DevicePool,
  Leaderboard,
  PerIpLimit,
  TokenBucket,
  encodeSample,
  parseSample,
  points,
  poolEurids,
  telegram,
} from './game.js';
import { randomName } from './names.js';

describe('shake game', () => {
  it('names the pool <prefix>0000 onwards and refuses a bad prefix', () => {
    expect(poolEurids('FFFE', 3)).toEqual(['FFFE0000', 'FFFE0001', 'FFFE0002']);
    expect(poolEurids('FFFE', 300).at(-1)).toBe('FFFE012B');
    expect(() => poolEurids('fffe', 1)).toThrow();
    expect(() => poolEurids('FFFEE', 1)).toThrow();
  });

  it('hands out each device once, and a released one again last', () => {
    const pool = new DevicePool(['A', 'B']);
    expect(pool.acquire()).toBe('A');
    expect(pool.acquire()).toBe('B');
    expect(pool.acquire()).toBeUndefined();
    pool.release('A');
    expect(pool.available).toBe(1);
    expect(pool.acquire()).toBe('A');
  });

  it('limits connections per IP', () => {
    const limit = new PerIpLimit(2);
    expect(limit.tryAdd('1.2.3.4')).toBe(true);
    expect(limit.tryAdd('1.2.3.4')).toBe(true);
    expect(limit.tryAdd('1.2.3.4')).toBe(false);
    expect(limit.tryAdd('5.6.7.8')).toBe(true);
    limit.remove('1.2.3.4');
    expect(limit.tryAdd('1.2.3.4')).toBe(true);
  });

  it('lets a burst through, then the rate', () => {
    const b = new TokenBucket(10, 5, 0);
    const taken = Array.from({ length: 8 }, () => b.take(0)).filter(Boolean);
    expect(taken).toHaveLength(5);
    expect(b.take(50)).toBe(false); // half a token
    expect(b.take(100)).toBe(true); // one more after 100 ms
  });

  it('parses "mean,peak" and nothing else', () => {
    expect(parseSample('9.81,24.5')).toEqual({ accel: 9.81, peak: 24.5 });
    expect(parseSample('9.8,1e9')).toEqual({ accel: 9.8, peak: 51 }); // clamped
    expect(parseSample('20,10')).toEqual({ accel: 20, peak: 20 }); // peak >= mean
    for (const bad of [
      '',
      '1',
      '1,2,3',
      'a,b',
      '-1,5',
      'NaN,1',
      'Infinity,1',
      '1,'.repeat(20),
    ])
      expect(parseSample(bad)).toBeNull();
  });

  it('encodes a telegram the ingest parses and the A5-3F-7F profile decodes', () => {
    const data = encodeSample({ accel: 9.8, peak: 40 }, 263); // counter wraps at 256
    expect(data).toBe('31C80708');
    const t = parseTelegram(
      telegram('FFFE0001', data, new Date('2026-12-25T00:00:00Z')),
    );
    expect(t).toEqual({
      senderId: 'FFFE0001',
      rorg: 'A5',
      data: '31C80708',
      rssi: undefined,
      receivedAt: '2026-12-25T00:00:00.000Z',
    });
    expect(decodeTelegram('A5-3F-7F', t!.rorg, t!.data)).toEqual({
      kind: 'data',
      values: { accelMs2: 9.8, peakMs2: 40, seq: 7 },
    });
  });

  it('scores only what goes past gravity', () => {
    expect(points({ accel: 9.8, peak: 9.5 })).toBe(0);
    expect(points({ accel: 12, peak: 29.81 })).toBeCloseTo(20);
  });

  it('keeps the best rounds, earlier first on a tie', () => {
    const board = new Leaderboard(2);
    expect(board.add({ name: 'a', score: 10, at: 1 })).toBe(1);
    expect(board.add({ name: 'b', score: 30, at: 2 })).toBe(1);
    expect(board.add({ name: 'c', score: 10, at: 3 })).toBeUndefined();
    expect(board.add({ name: 'd', score: 20, at: 4 })).toBe(2);
    expect(board.entries.map((s) => s.name)).toEqual(['b', 'd']);
  });

  it('makes up names from fixed words only', () => {
    expect(randomName(() => 0)).toBe('Brave Gecko 10');
    expect(randomName(() => 0.999)).toMatch(/^Zesty Kancil 99$/);
  });
});
