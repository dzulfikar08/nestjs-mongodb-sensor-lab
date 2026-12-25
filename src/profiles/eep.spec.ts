import { describe, expect, it } from 'bun:test';
import { decodeTelegram } from './eep.js';

describe('decodeTelegram', () => {
  it('decodes A5-02-05 temperature (inverted scale)', () => {
    // DB1 = 0x80 (128) -> (255-128)*40/255 = 19.9 °C; DB0 = 0x08 (data telegram)
    expect(decodeTelegram('A5-02-05', 'A5', '00008008')).toEqual({
      kind: 'data',
      values: { temperatureC: 19.9 },
    });
  });

  it('decodes A5-09-04 CO2/humidity/temperature', () => {
    // humidity 100/2 = 50 %, CO2 80*10 = 800 ppm, temp 120*51/255 = 24 °C
    expect(decodeTelegram('A5-09-04', 'A5', '64507808')).toEqual({
      kind: 'data',
      values: { humidityPct: 50, co2Ppm: 800, temperatureC: 24 },
    });
  });

  it('decodes A5-07-01 occupancy', () => {
    expect(decodeTelegram('A5-07-01', 'A5', 'C800C809')).toEqual({
      kind: 'data',
      values: { supplyV: 4, motion: true },
    });
  });

  it('decodes A5-3F-7F phone motion (the shake game)', () => {
    // 49 -> 9.8 m/s² (at rest), 200 -> 40 m/s², counter 7
    expect(decodeTelegram('A5-3F-7F', 'A5', '31C80708')).toEqual({
      kind: 'data',
      values: { accelMs2: 9.8, peakMs2: 40, seq: 7 },
    });
  });

  it('decodes D5-00-01 contact', () => {
    expect(decodeTelegram('D5-00-01', 'D5', '09')).toEqual({
      kind: 'data',
      values: { closed: true },
    });
    expect(decodeTelegram('D5-00-01', 'D5', '08')).toEqual({
      kind: 'data',
      values: { closed: false },
    });
  });

  it('treats LRN bit 0 as teach-in, not data', () => {
    expect(decodeTelegram('A5-02-05', 'A5', '00008000')).toEqual({
      kind: 'teach-in',
    });
  });

  it('rejects wrong length, wrong rorg and unknown profiles', () => {
    expect(decodeTelegram('A5-02-05', 'A5', '0008').kind).toBe('error');
    expect(decodeTelegram('A5-02-05', 'D5', '00008008').kind).toBe('error');
    expect(decodeTelegram('F6-02-01', 'F6', '30').kind).toBe('error');
  });
});
