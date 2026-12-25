// Equipment profiles (EEP codes such as A5-09-04): how to turn a radio telegram's
// data bytes into named values. Real platforms support hundreds; this lab has five.
// Formulas follow the public profile specification (2.6) as I understand it. Check
// the spec before relying on the exact scaling.
//
// Byte naming follows the spec: a 4BS telegram has 4 data bytes DB3 DB2 DB1 DB0
// (DB3 is sent first). DB0 bit 3 is the LRN bit: 0 = teach-in, 1 = data.

export type Values = Record<string, number | boolean>;

export interface Profile {
  eep: string;
  rorg: 'A5' | 'D5';
  title: string;
  dataLength: number;
  fields: string[];
  decode(data: Uint8Array): Values;
}

const round = (n: number, digits = 1) => Number(n.toFixed(digits));

export const PROFILES: Record<string, Profile> = {
  'A5-02-05': {
    eep: 'A5-02-05',
    rorg: 'A5',
    title: 'Temperature sensor, 0 to 40 °C',
    dataLength: 4,
    fields: ['temperatureC'],
    // DB1: 255 = 0 °C, 0 = 40 °C (inverted scale)
    decode: (d) => ({ temperatureC: round(((255 - d[2]) * 40) / 255) }),
  },
  'A5-07-01': {
    eep: 'A5-07-01',
    rorg: 'A5',
    title: 'Occupancy sensor (PIR)',
    dataLength: 4,
    fields: ['supplyV', 'motion'],
    // DB3: supply voltage 0..250 -> 0..5 V; DB1: PIR status, >= 128 means motion
    decode: (d) => ({
      supplyV: round((d[0] * 5) / 250, 2),
      motion: d[2] >= 128,
    }),
  },
  'A5-09-04': {
    eep: 'A5-09-04',
    rorg: 'A5',
    title: 'CO2, humidity and temperature sensor',
    dataLength: 4,
    fields: ['humidityPct', 'co2Ppm', 'temperatureC'],
    // DB3: humidity 0..200 -> 0..100 %; DB2: CO2 0..255 -> 0..2550 ppm; DB1: temp 0..255 -> 0..51 °C
    decode: (d) => ({
      humidityPct: round(d[0] / 2),
      co2Ppm: d[1] * 10,
      temperatureC: round((d[2] * 51) / 255),
    }),
  },
  // A5-3F-7F is the spec's "manufacturer specific" 4BS profile: only the LRN bit is
  // fixed, the rest is the manufacturer's. Here the manufacturer is the shake game
  // (src/shake/): a phone's motion over 100 ms. The counter keeps two readings with the
  // same motion in one second apart, or INGEST_DEDUPE=key would drop the second.
  'A5-3F-7F': {
    eep: 'A5-3F-7F',
    rorg: 'A5',
    title: 'Phone motion (shake game), manufacturer specific',
    dataLength: 4,
    fields: ['accelMs2', 'peakMs2', 'seq'],
    // DB3: mean acceleration over the window, DB2: its peak, both 0..255 -> 0..51 m/s²
    // (gravity included, so a phone at rest reads about 9.8); DB1: a counter, 0..255
    decode: (d) => ({
      accelMs2: round((d[0] * 51) / 255),
      peakMs2: round((d[1] * 51) / 255),
      seq: d[2],
    }),
  },
  'D5-00-01': {
    eep: 'D5-00-01',
    rorg: 'D5',
    title: 'Single input contact (door/window)',
    dataLength: 1,
    fields: ['closed'],
    // bit 0: 1 = closed, 0 = open
    decode: (d) => ({ closed: (d[0] & 0x01) === 1 }),
  },
};

export type DecodeResult =
  | { kind: 'data'; values: Values }
  | { kind: 'teach-in' }
  | { kind: 'error'; reason: string };

export function decodeTelegram(
  eep: string,
  rorg: string,
  dataHex: string,
): DecodeResult {
  const profile = PROFILES[eep];
  if (!profile) return { kind: 'error', reason: `unsupported profile ${eep}` };
  if (rorg.toUpperCase() !== profile.rorg) {
    return {
      kind: 'error',
      reason: `rorg ${rorg} does not match profile ${eep}`,
    };
  }
  if (!/^([0-9a-fA-F]{2})+$/.test(dataHex))
    return { kind: 'error', reason: 'data is not hex' };
  const data = Uint8Array.from(Buffer.from(dataHex, 'hex'));
  if (data.length !== profile.dataLength) {
    return {
      kind: 'error',
      reason: `expected ${profile.dataLength} data bytes, got ${data.length}`,
    };
  }
  const lrnByte = data[data.length - 1];
  if ((lrnByte & 0x08) === 0) return { kind: 'teach-in' };
  return { kind: 'data', values: profile.decode(data) };
}
