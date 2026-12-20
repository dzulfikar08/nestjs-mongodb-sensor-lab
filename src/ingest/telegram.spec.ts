import { describe, expect, it } from 'bun:test';
import { parseTelegram } from './telegram.js';

describe('parseTelegram', () => {
  it('reads a gateway message', () => {
    const t = parseTelegram(
      '{"senderId":"0501A2B3","rorg":"A5","data":"5A2D6E08","rssi":-61,"receivedAt":"2026-12-17T08:00:00Z"}',
    );
    expect(t).toEqual({
      senderId: '0501A2B3',
      rorg: 'A5',
      data: '5A2D6E08',
      rssi: -61,
      receivedAt: '2026-12-17T08:00:00Z',
    });
  });

  it('drops optional fields of the wrong type', () => {
    expect(
      parseTelegram(
        '{"senderId":"0501A2B3","rorg":"D5","data":"09","rssi":"strong"}',
      )?.rssi,
    ).toBeUndefined();
  });

  it('rejects what is not a telegram', () => {
    expect(parseTelegram('not json')).toBeNull();
    expect(parseTelegram('null')).toBeNull();
    expect(parseTelegram('{"senderId":42,"rorg":"A5","data":"00"}')).toBeNull();
  });
});
