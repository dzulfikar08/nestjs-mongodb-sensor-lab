import { describe, expect, it } from 'bun:test';
import { signWebhook } from '@nestjs/webhooks/testing';
import { newSecret, retryDelayMs, signatureHeaders } from './signing.js';

describe('webhook signing', () => {
  it('signs as Standard Webhooks does (checked against @nestjs/webhooks)', () => {
    const secret = newSecret();
    const body = '{"type":"threshold.crossed","data":{"value":1200}}';
    const now = new Date('2026-12-23T12:00:00.000Z');
    const ours = signatureHeaders(secret, 'msg_1', body, now);
    const theirs = signWebhook({
      scheme: 'standard',
      secret,
      payload: body,
      id: 'msg_1',
      timestamp: now,
    });
    expect(ours['webhook-signature']).toBe(theirs.headers['webhook-signature']);
    expect(ours['webhook-timestamp']).toBe('1798027200');
  });

  it('makes 32-byte secrets', () => {
    const s = newSecret();
    expect(s.startsWith('whsec_')).toBe(true);
    expect(Buffer.from(s.slice(6), 'base64')).toHaveLength(32);
  });

  it('backs off exponentially, with jitter, at most an hour', () => {
    const none = () => 0;
    expect([1, 2, 3, 4].map((a) => retryDelayMs(a, 10_000, none))).toEqual([
      10_000, 20_000, 40_000, 80_000,
    ]);
    expect(retryDelayMs(30, 10_000, none)).toBe(3_600_000);
    expect(retryDelayMs(1, 10_000, () => 0.999)).toBeGreaterThan(8_000);
  });
});
