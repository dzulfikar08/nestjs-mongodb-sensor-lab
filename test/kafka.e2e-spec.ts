// The Kafka path against a real broker and MongoDB (test/e2e-kafka-env.ts): telegrams
// in, readings stored and published; Flink's results (written here by hand) in, served
// by the API. JSON, or Avro with E2E_SCHEMA_REGISTRY_URL (the same codecs as the app). The Flink job itself is tested in flink/ (mvn verify).
import { afterAll, beforeAll, describe, expect, it } from 'bun:test';
import { getConnectionToken } from '@nestjs/mongoose';
import { Test } from '@nestjs/testing';
import type { INestApplication } from '@nestjs/common';
import {
  Admin,
  Consumer,
  MessagesStreamModes,
  stringDeserializer,
} from '@platformatic/kafka';
import mongoose, { type Connection } from 'mongoose';
import request from 'supertest';
import type { App } from 'supertest/types.js';
import { AppModule } from '@/app.module.js';
import { createProducer } from '@/common/kafka.js';
import { codecFor, schemas } from '@/common/schema-registry.js';
import { kafkaConfig, type KafkaConfig } from '@/config/kafka.config.js';
import type { ReadingEvent } from '@/ingest/readings-publisher.js';

const env = process.env as Record<string, string>;
const topics = [
  env.KAFKA_TELEGRAMS_TOPIC,
  env.KAFKA_READINGS_TOPIC,
  env.KAFKA_ROOM_STATS_TOPIC,
  env.KAFKA_ALERTS_TOPIC,
];
const brokers = env.KAFKA_BROKERS.split(',');
const admin = { 'x-admin-token': 'test-admin' };

// Polls until check() returns something truthy, or fails after `ms`.
async function eventually<T>(
  check: () => Promise<T | null | false>,
  ms = 20_000,
): Promise<T> {
  const until = Date.now() + ms;
  for (;;) {
    const v = await check();
    if (v) return v;
    if (Date.now() > until) throw new Error('timed out waiting');
    await new Promise((r) => setTimeout(r, 200));
  }
}

describe('Kafka path (e2e)', () => {
  let app: INestApplication;
  let producer: ReturnType<typeof createProducer>;
  let kafka: KafkaConfig;
  const server = () => app.getHttpServer() as App;
  // A string goes as it is; an object as the topic's codec writes it (JSON for the
  // telegrams, which the gateways send).
  const encode = (topic: string, value: unknown) => {
    if (typeof value === 'string') return Promise.resolve(Buffer.from(value));
    if (topic === kafka.roomStatsTopic)
      return codecFor(kafka, topic, schemas.roomStats).encode(value);
    if (topic === kafka.alertsTopic)
      return codecFor(kafka, topic, schemas.alert).encode(value);
    return Promise.resolve(Buffer.from(JSON.stringify(value)));
  };
  const send = async (
    topic: string,
    value: unknown,
    key = 'k',
    gateway = 'gw-1',
  ) =>
    producer.send({
      messages: [
        {
          topic,
          key,
          value: await encode(topic, value),
          headers: { gateway },
        },
      ],
    });

  beforeAll(async () => {
    // Retried: in CI the broker container may still be starting.
    const a = new Admin({ clientId: 'e2e-admin', bootstrapBrokers: brokers });
    await eventually(
      () =>
        a.createTopics({ topics, partitions: 3, replicas: 1 }).then(
          () => true,
          () => false,
        ),
      60_000,
    );
    await a.close();
    const conn = await mongoose
      .createConnection(process.env.MONGODB_URI!)
      .asPromise();
    await conn.dropDatabase();
    await conn.close();
    const moduleRef = await Test.createTestingModule({
      imports: [AppModule],
    }).compile();
    app = moduleRef.createNestApplication();
    await app.init();
    kafka = app.get<KafkaConfig>(kafkaConfig.KEY);
    producer = createProducer(kafka, 'e2e-producer');
  });

  afterAll(async () => {
    await producer?.close();
    await app?.get<Connection>(getConnectionToken()).dropDatabase();
    await app?.close();
    const a = new Admin({ clientId: 'e2e-admin', bootstrapBrokers: brokers });
    await a.deleteTopics({ topics }).catch(() => {});
    await a.close();
  });

  it('stores telegrams from the topic and publishes the readings', async () => {
    const http = request(server());
    const tenant = (
      await http.post('/tenants').set(admin).send({ name: 'K' }).expect(201)
    ).body as { id: string; apiKey: string };
    await http
      .post('/devices')
      .set('x-api-key', tenant.apiKey)
      .send({
        eurid: '0581A3F2',
        eep: 'A5-02-05',
        name: 'Lab temp',
        location: 'Lab',
      })
      .expect(201);

    // 0xA0 in DB1 = 40 * (255 - 160) / 255 = 14.9 °C. Two gateways hear it; then garbage.
    const telegram = {
      senderId: '0581A3F2',
      rorg: 'A5',
      data: '0000A008',
      rssi: -61,
      receivedAt: '2026-12-21T10:00:00.000Z',
    };
    await send(kafka.telegramsTopic, telegram, '0581A3F2', 'gw-1');
    await send(kafka.telegramsTopic, telegram, '0581A3F2', 'gw-2');
    await send(kafka.telegramsTopic, 'not json', 'x');

    const readings = await eventually(async () => {
      const res = await http
        .get('/devices/0581A3F2/readings')
        .set('x-api-key', tenant.apiKey)
        .expect(200);
      const body = res.body as { values: unknown }[];
      return body.length ? body : null;
    });
    // The gateways' two copies are one reading (INGEST_DEDUPE=key).
    expect(readings).toHaveLength(1);
    expect(readings[0].values).toEqual({ temperatureC: 14.9 });

    // Both copies are published (at least once), with the same id for Flink to dedupe.
    const consumer = new Consumer({
      clientId: 'e2e-readings',
      groupId: `${kafka.clientId}-check`,
      bootstrapBrokers: brokers,
      deserializers: {
        key: stringDeserializer,
        value: (data?: Buffer) => data ?? Buffer.alloc(0),
        headerKey: stringDeserializer,
        headerValue: stringDeserializer,
      },
    });
    const codec = codecFor<ReadingEvent>(
      kafka,
      kafka.readingsTopic,
      schemas.reading,
    );
    const stream = await consumer.consume({
      topics: [kafka.readingsTopic],
      mode: MessagesStreamModes.EARLIEST,
      maxWaitTime: 200,
    });
    const events: ReadingEvent[] = [];
    for await (const msg of stream) {
      const event = await codec.decode(msg.value);
      if (event) events.push(event);
      if (events.length === 2) break;
    }
    await stream.close();
    await consumer.close(true);
    expect(new Set(events.map((e) => e.id)).size).toBe(1);
    expect(events[0]).toMatchObject({
      tenantId: tenant.id,
      deviceId: '0581A3F2',
      eep: 'A5-02-05',
      room: 'Lab',
      ts: Date.parse(telegram.receivedAt),
      values: { temperatureC: 14.9 },
    });

    const stats = (
      await http
        .get('/ingest/stats')
        .set({ 'x-admin-token': 'test-admin' })
        .expect(200)
    ).body as Record<string, number>;
    expect(stats).toMatchObject({ stored: 1, duplicate: 1, invalid: 1 });
  });

  it('keeps the stream results and serves them', async () => {
    const http = request(server());
    const tenant = (
      await http.post('/tenants').set(admin).send({ name: 'R' }).expect(201)
    ).body as { id: string; apiKey: string };
    const start = Date.now() - 10 * 60_000;
    const stats = {
      id: `${tenant.id}|Floor 1|${start}`,
      tenantId: tenant.id,
      room: 'Floor 1',
      windowStart: start,
      windowEnd: start + 300_000,
      readings: 12,
      devices: 3,
      fields: { temperatureC: { avg: 21.5, min: 20, max: 23, count: 8 } },
      flags: { motion: { share: 0.25, count: 4 } },
    };
    const opened = {
      id: `0581A3F2|${start}`,
      tenantId: tenant.id,
      deviceId: '0581A3F2',
      room: 'Floor 1',
      openedAt: start,
    };
    // A repeat (the job's sink is at least once), a bad message, and an alert that
    // opens and then closes.
    await send(kafka.roomStatsTopic, stats);
    await send(kafka.roomStatsTopic, stats);
    await send(kafka.roomStatsTopic, '{"id":"broken"}');
    await send(
      kafka.alertsTopic,
      { ...opened, type: 'door-open', at: start + 600_000 },
      '0581A3F2',
    );

    const open = await eventually(async () => {
      const res = await http
        .get('/alerts')
        .set('x-api-key', tenant.apiKey)
        .expect(200);
      const body = res.body as unknown[];
      return body.length ? body : null;
    });
    expect(open).toEqual([
      {
        kind: 'door-open-too-long',
        deviceId: '0581A3F2',
        room: 'Floor 1',
        openedAt: new Date(start).toISOString(),
        raisedAt: new Date(start + 600_000).toISOString(),
        closedAt: null,
      },
    ]);

    await send(
      kafka.alertsTopic,
      { ...opened, type: 'door-closed', at: start + 660_000 },
      '0581A3F2',
    );
    await eventually(async () => {
      const res = await http
        .get('/alerts')
        .set('x-api-key', tenant.apiKey)
        .expect(200);
      return (res.body as unknown[]).length === 0;
    });
    const all = (
      await http
        .get('/alerts?state=all')
        .set('x-api-key', tenant.apiKey)
        .expect(200)
    ).body as { closedAt: string }[];
    expect(all[0].closedAt).toBe(new Date(start + 660_000).toISOString());

    const rooms = (
      await http.get('/rooms/stats').set('x-api-key', tenant.apiKey).expect(200)
    ).body as unknown[];
    expect(rooms).toEqual([
      {
        room: 'Floor 1',
        windowStart: new Date(start).toISOString(),
        windowEnd: new Date(start + 300_000).toISOString(),
        readings: 12,
        devices: 3,
        fields: stats.fields,
        flags: stats.flags,
      },
    ]);
    // Tenant isolation holds here too.
    const other = (
      await http.post('/tenants').set(admin).send({ name: 'S' }).expect(201)
    ).body as { apiKey: string };
    await http
      .get('/rooms/stats')
      .set('x-api-key', other.apiKey)
      .expect(200)
      .expect([]);
    await http
      .get('/rooms/stats?from=2026-12-02&to=2026-12-01')
      .set('x-api-key', tenant.apiKey)
      .expect(400);
  });
});
