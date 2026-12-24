import { describe, expect, it } from 'bun:test';
import { BrokerMetrics } from './metrics.js';

describe('BrokerMetrics', () => {
  it('turns $SYS values into Prometheus metrics', () => {
    const m = new BrokerMetrics();
    expect(m.update('$SYS/broker/publish/messages/dropped', '42', 1000)).toBe(
      true,
    );
    expect(m.update('$SYS/broker/store/messages/count', '7', 1000)).toBe(true);
    const text = m.render(60_000, 2000);
    expect(text).toContain('mosquitto_up 1\n');
    expect(text).toContain(
      '# TYPE mosquitto_publish_messages_dropped_total counter',
    );
    expect(text).toContain('mosquitto_publish_messages_dropped_total 42\n');
    expect(text).toContain('mosquitto_store_messages 7\n');
    // Not received yet: left out rather than reported as 0.
    expect(text).not.toContain('mosquitto_clients_connected');
  });

  it('ignores other topics and values that are not numbers', () => {
    const m = new BrokerMetrics();
    expect(m.update('$SYS/broker/version', 'mosquitto 2.1.4')).toBe(false);
    expect(m.update('$SYS/broker/store/messages/count', 'n/a')).toBe(false);
    expect(m.update('$SYS/broker/store/messages/count', '')).toBe(false);
    expect(m.render(60_000)).toContain('mosquitto_up 0\n');
  });

  it('reports down when the updates stop', () => {
    const m = new BrokerMetrics();
    m.update('$SYS/broker/clients/connected', '3', 1000);
    expect(m.render(60_000, 61_000)).toContain('mosquitto_up 1\n');
    expect(m.render(60_000, 61_001)).toContain('mosquitto_up 0\n');
  });
});
