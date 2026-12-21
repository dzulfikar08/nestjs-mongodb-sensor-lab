import { describe, expect, it } from 'bun:test';
import { javaPartitioner } from './kafka.js';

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
