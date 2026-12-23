import { describe, expect, it } from 'bun:test';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { connectionOptions, javaPartitioner } from './kafka.js';

describe('connectionOptions', () => {
  const base = { tls: false, tlsCaFile: undefined, sasl: undefined } as const;
  it('adds nothing for plaintext', () => {
    expect(connectionOptions(base as never)).toEqual({});
  });
  it('passes SASL through and reads the CA file for TLS', () => {
    const dir = mkdtempSync(join(tmpdir(), 'kafka-ca-'));
    const ca = join(dir, 'ca.crt');
    writeFileSync(ca, 'PEM');
    const sasl = {
      mechanism: 'SCRAM-SHA-512' as const,
      username: 'u',
      password: 'p',
    };
    const o = connectionOptions({ tls: true, tlsCaFile: ca, sasl } as never);
    expect(o.sasl).toEqual(sasl);
    expect(o.tls?.ca?.toString()).toBe('PEM');
    expect(connectionOptions({ ...base, tls: true } as never)).toEqual({
      tls: {},
    });
  });
});

describe('javaPartitioner', () => {
  it("hashes a key as Kafka's Java client does", () => {
    // Expected values from a separate reimplementation of Kafka's Utils.murmur2 (in
    // mqtt-kafka-ingress's tests, where it matches librdkafka's murmur2_random on a
    // real broker). The library's default partitioner gives 3669672031 and 2738096273
    // for the first and last: it keeps the sign bit.
    const java: Record<string, number> = {
      '0181A200': 1522188383,
      '0181A2B3': 657829551,
      FFD10233: 1916987810,
      'gw-1': 590612625,
    };
    for (const [k, v] of Object.entries(java))
      expect(javaPartitioner(Buffer.from(k))).toBe(v);
  });

  it('spreads unkeyed messages round robin', () => {
    const a = javaPartitioner(undefined);
    expect(javaPartitioner(undefined)).toBe(a + 1);
  });
});
