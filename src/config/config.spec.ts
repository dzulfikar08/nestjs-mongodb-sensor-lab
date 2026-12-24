import { describe, expect, it } from 'bun:test';
import { appConfig } from './app.config.js';
import { flag, int, oneOf, required } from './env.js';
import { ingestConfig } from './ingest.config.js';
import { kafkaConfig } from './kafka.config.js';

describe('env parsers', () => {
  it('treats empty strings as unset', () => {
    expect(int({ X: '' }, 'X', 7)).toBe(7);
    expect(() => required({ X: ' ' }, 'X')).toThrow('X must be set');
  });

  it('rejects values that would otherwise be read wrongly', () => {
    expect(() => int({ X: '5s' }, 'X', 1)).toThrow();
    expect(() => flag({ X: 'yes' }, 'X', true)).toThrow();
    expect(() =>
      oneOf({ X: 'Landing' }, 'X', ['direct', 'landing'], 'direct'),
    ).toThrow();
  });

  it('parses the forms the benchmarks pass', () => {
    expect(flag({ X: '0' }, 'X', true)).toBe(false);
    expect(int({ X: '60000' }, 'X', 1)).toBe(60000);
    expect(oneOf({ X: 'landing' }, 'X', ['direct', 'landing'], 'direct')).toBe(
      'landing',
    );
  });
});

describe('ingest config', () => {
  // Reads process.env, so each call sets it up and puts it back.
  const load = (env: Record<string, string>) => {
    const saved = { ...process.env };
    for (const k of Object.keys(process.env))
      if (k.startsWith('INGEST_') || k.startsWith('AMQP_'))
        delete process.env[k];
    Object.assign(process.env, env);
    try {
      return ingestConfig();
    } finally {
      process.env = saved;
    }
  };

  it('defaults to MQTT, the path the benchmarks measured', () => {
    const c = load({});
    expect(c.source).toBe('mqtt');
    expect(c.amqpUrl).toBeUndefined();
  });

  it('requires AMQP_URL with INGEST_SOURCE=amqp', () => {
    expect(() => load({ INGEST_SOURCE: 'amqp' })).toThrow(
      'AMQP_URL must be set',
    );
    expect(() => load({ INGEST_SOURCE: 'nats' })).toThrow();
  });

  it('caps waiting MQTT telegrams at a hundred batches by default', () => {
    expect(load({}).mqttMaxPending).toBe(50_000);
    expect(load({ INGEST_BATCH: '1000' }).mqttMaxPending).toBe(100_000);
    expect(load({ INGEST_MAX_PENDING: '0' }).mqttMaxPending).toBe(0);
  });

  it('prefetches ten batches by default', () => {
    const c = load({
      INGEST_SOURCE: 'amqp',
      AMQP_URL: 'amqp://u:p@h:5672',
      INGEST_BATCH: '200',
    });
    expect(c.amqpQueue).toBe('sensorgrid.telegrams');
    expect(c.amqpPrefetch).toBe(2000);
    expect(
      load({
        INGEST_SOURCE: 'amqp',
        AMQP_URL: 'x',
        AMQP_PREFETCH: '50',
      }).amqpPrefetch,
    ).toBe(50);
  });
});

describe('app config', () => {
  const load = (env: Record<string, string>) => {
    const saved = { ...process.env };
    process.env = { MONGODB_URI: 'mongodb://x', ...env };
    try {
      return appConfig();
    } finally {
      process.env = saved;
    }
  };

  it('refuses a short admin token in production only', () => {
    expect(() =>
      load({ NODE_ENV: 'production', ADMIN_TOKEN: 'change-me' }),
    ).toThrow('at least 32');
    expect(
      load({ NODE_ENV: 'production', ADMIN_TOKEN: 'x'.repeat(32) }).adminToken,
    ).toHaveLength(32);
    expect(load({ ADMIN_TOKEN: 'change-me' }).adminToken).toBe('change-me');
  });

  it('leaves rate limiting and access logs off by default (the benchmarks)', () => {
    const c = load({ ADMIN_TOKEN: 't' });
    expect(c.rateLimitPerMin).toBe(0);
    expect(c.accessLog).toBe(false);
    expect(c.logFormat).toBe('text');
    expect(() => load({ ADMIN_TOKEN: 't', LOG_FORMAT: 'xml' })).toThrow();
  });
});

describe('kafka config', () => {
  const load = (env: Record<string, string>) => {
    const saved = { ...process.env };
    process.env = { ...env };
    try {
      return kafkaConfig();
    } finally {
      process.env = saved;
    }
  };

  it('is off unless something uses Kafka', () => {
    expect(load({}).brokers).toEqual([]);
  });

  it('needs brokers for the Kafka ingest and for the results consumer', () => {
    expect(() => load({ INGEST_SOURCE: 'kafka' })).toThrow(
      'KAFKA_BROKERS must be set',
    );
    expect(() => load({ KAFKA_RESULTS: '1' })).toThrow(
      'KAFKA_BROKERS must be set',
    );
    expect(
      load({ INGEST_SOURCE: 'kafka', KAFKA_BROKERS: 'a:9092, b:9092' }).brokers,
    ).toEqual(['a:9092', 'b:9092']);
  });

  it('uses no TLS or SASL unless asked, as compose and the benchmarks run', () => {
    const c = load({ INGEST_SOURCE: 'kafka', KAFKA_BROKERS: 'a:9092' });
    expect(c.sasl).toBeUndefined();
    expect(c.tls).toBe(false);
  });

  it('turns on SCRAM with a username, and TLS with a CA file', () => {
    const on = {
      INGEST_SOURCE: 'kafka',
      KAFKA_BROKERS: 'a:9092',
      KAFKA_SASL_USERNAME: 'ingest',
    };
    expect(() => load(on)).toThrow('KAFKA_SASL_PASSWORD must be set');
    const c = load({
      ...on,
      KAFKA_SASL_PASSWORD: 'pw',
      KAFKA_TLS_CA_FILE: '/etc/kafka-ca/ca.crt',
    });
    expect(c.sasl).toEqual({
      mechanism: 'SCRAM-SHA-512',
      username: 'ingest',
      password: 'pw',
    });
    expect(c.tls).toBe(true);
    expect(c.tlsCaFile).toBe('/etc/kafka-ca/ca.crt');
    expect(() => load({ ...on, KAFKA_SASL_MECHANISM: 'scram' })).toThrow();
  });

  it('uses JSON unless a schema registry is set, with its user and CA', () => {
    const on = { INGEST_SOURCE: 'kafka', KAFKA_BROKERS: 'a:9092' };
    expect(load(on).schemaRegistry).toBeUndefined();
    expect(
      load({ ...on, SCHEMA_REGISTRY_URL: 'http://registry:8081/' })
        .schemaRegistry,
    ).toEqual({
      url: 'http://registry:8081',
      username: undefined,
      password: undefined,
      caFile: undefined,
    });
    const secured = {
      ...on,
      SCHEMA_REGISTRY_URL: 'https://registry:8081',
      SCHEMA_REGISTRY_USERNAME: 'ingest',
    };
    expect(() => load(secured)).toThrow('SCHEMA_REGISTRY_PASSWORD must be set');
    expect(
      load({
        ...secured,
        SCHEMA_REGISTRY_PASSWORD: 'pw',
        SCHEMA_REGISTRY_CA_FILE: '/ca.crt',
      }).schemaRegistry,
    ).toEqual({
      url: 'https://registry:8081',
      username: 'ingest',
      password: 'pw',
      caFile: '/ca.crt',
    });
  });

  it('publishes readings unless the topic is set empty', () => {
    const on = { INGEST_SOURCE: 'kafka', KAFKA_BROKERS: 'a:9092' };
    expect(load(on).readingsTopic).toBe('sensorgrid.readings');
    expect(load({ ...on, KAFKA_READINGS_TOPIC: '' }).readingsTopic).toBe('');
  });
});
