// Needs the local Mongo from docker-compose (bun run infra:up). Uses its own database,
// set in test/e2e-env.ts.
import { afterAll, beforeAll, describe, expect, it } from 'bun:test';
import { getConnectionToken } from '@nestjs/mongoose';
import { Test } from '@nestjs/testing';
import type { NestExpressApplication } from '@nestjs/platform-express';
import { SwaggerModule } from '@nestjs/swagger';
import mongoose, { type Connection } from 'mongoose';
import request from 'supertest';
import type { App } from 'supertest/types.js';
import { AppModule } from '@/app.module.js';
import { configureHttp } from '@/common/http.js';
import { appConfig, type AppConfig } from '@/config/app.config.js';
import { DevicesService } from '@/devices/devices.service.js';
import { TelegramProcessor } from '@/ingest/telegram-processor.js';
import { Reading } from '@/readings/reading.schema.js';
import { ReadingsRollup } from '@/readings/readings-rollup.js';
import { WebhooksService } from '@/webhooks/webhooks.service.js';
import { openApiConfig } from '@/openapi.js';
import { signWebhook } from '@nestjs/webhooks/testing';

describe('tenant isolation (e2e)', () => {
  let app: NestExpressApplication;
  // getHttpServer() is typed any; name the type once here.
  const server = () => app.getHttpServer() as App;
  type Tenant = { id: string; apiKey: string };
  const admin = { 'x-admin-token': 'test-admin' };

  beforeAll(async () => {
    // Drop before the app starts: Mongoose builds collections and indexes (like the
    // unique eurid) when models initialise, and a drop afterwards would remove them.
    const conn = await mongoose
      .createConnection(process.env.MONGODB_URI!)
      .asPromise();
    await conn.dropDatabase();
    await conn.close();
    const moduleRef = await Test.createTestingModule({
      imports: [AppModule],
    }).compile();
    // The same HTTP stack as main.ts: headers, body limit, request ids.
    app = moduleRef.createNestApplication<NestExpressApplication>({
      bodyParser: false,
    });
    configureHttp(app, app.get<AppConfig>(appConfig.KEY));
    await app.init();
  });

  afterAll(async () => {
    await app.get<Connection>(getConnectionToken()).dropDatabase();
    await app.close();
  });

  it("one tenant cannot see or delete another tenant's device", async () => {
    const http = request(server());
    const a = (
      await http.post('/tenants').set(admin).send({ name: 'A' }).expect(201)
    ).body as Tenant;
    const b = (
      await http.post('/tenants').set(admin).send({ name: 'B' }).expect(201)
    ).body as Tenant;

    await http
      .post('/devices')
      .set('x-api-key', a.apiKey)
      .send({ eurid: '0501a2b3', eep: 'A5-02-05', name: 'Lobby' })
      .expect(201);

    const own = (
      await http.get('/devices/0501A2B3').set('x-api-key', a.apiKey).expect(200)
    ).body as Record<string, unknown>;
    // The response is the API's shape, not the MongoDB document.
    expect(own).toEqual({ eurid: '0501A2B3', eep: 'A5-02-05', name: 'Lobby' });
    await http.get('/devices/0501A2B3').set('x-api-key', b.apiKey).expect(404);
    await http
      .delete('/devices/0501A2B3')
      .set('x-api-key', b.apiKey)
      .expect(404);
    expect(
      (await http.get('/devices').set('x-api-key', b.apiKey).expect(200)).body,
    ).toEqual([]);
    // The radio ID is globally unique, so B cannot claim it either.
    await http
      .post('/devices')
      .set('x-api-key', b.apiKey)
      .send({ eurid: '0501A2B3', eep: 'A5-02-05', name: 'Mine now' })
      .expect(409);
  });

  it('soft-deletes a device, frees its radio ID and can restore it', async () => {
    const http = request(server());
    const tenant = async (name: string) =>
      (await http.post('/tenants').set(admin).send({ name }).expect(201))
        .body as Tenant;
    const a = { 'x-api-key': (await tenant('SA')).apiKey };
    const b = { 'x-api-key': (await tenant('SB')).apiKey };
    const eurid = '0501D0D0';
    const conn = app.get<Connection>(getConnectionToken());
    const rows = () => conn.collection('devices').countDocuments({ eurid });

    await http
      .post('/devices')
      .set(a)
      .send({ eurid, eep: 'A5-02-05', name: 'Lobby' })
      .expect(201);
    await http.delete(`/devices/${eurid}`).set(a).expect(204);

    // Gone from the API, but the row is kept.
    await http.get(`/devices/${eurid}`).set(a).expect(404);
    await http.get(`/devices/${eurid}/readings`).set(a).expect(404);
    await http.delete(`/devices/${eurid}`).set(a).expect(404);
    expect((await http.get('/devices').set(a).expect(200)).body).toEqual([]);
    const deleted = (await http.get('/devices/deleted').set(a).expect(200))
      .body as { eurid: string; deletedAt?: string }[];
    expect(deleted.map((d) => d.eurid)).toEqual([eurid]);
    expect(deleted[0].deletedAt).toBeString();
    expect(await rows()).toBe(1);

    // Another tenant can't see or restore it.
    expect(
      (await http.get('/devices/deleted').set(b).expect(200)).body,
    ).toEqual([]);
    await http.post(`/devices/${eurid}/restore`).set(b).expect(404);

    // The radio ID is free again: B commissions it, so A's restore conflicts.
    await http
      .post('/devices')
      .set(b)
      .send({ eurid, eep: 'A5-02-05', name: 'Moved here' })
      .expect(201);
    await http.post(`/devices/${eurid}/restore`).set(a).expect(409);
    expect(await rows()).toBe(2);

    // Once B lets it go, A gets the old device back, name and all.
    await http.delete(`/devices/${eurid}`).set(b).expect(204);
    const restored = (
      await http.post(`/devices/${eurid}/restore`).set(a).expect(200)
    ).body as Record<string, unknown>;
    expect(restored).toEqual({ eurid, eep: 'A5-02-05', name: 'Lobby' });
    await http.get(`/devices/${eurid}`).set(a).expect(200);
    expect(
      (await http.get('/devices/deleted').set(a).expect(200)).body,
    ).toEqual([]);
    await http.post(`/devices/${eurid}/restore`).set(a).expect(404);
  });

  it('moves "last seen" only forward when batches finish out of order', async () => {
    const http = request(server());
    const key = {
      'x-api-key': (
        (
          await http
            .post('/tenants')
            .set(admin)
            .send({ name: 'LS' })
            .expect(201)
        ).body as Tenant
      ).apiKey,
    };
    const eurid = '0501E0E0';
    await http
      .post('/devices')
      .set(key)
      .send({ eurid, eep: 'A5-02-05', name: 'Hall' })
      .expect(201);
    const devices = app.get(DevicesService);
    const seen = async () =>
      (await http.get(`/devices/${eurid}`).set(key).expect(200)).body as {
        lastSeenAt?: string;
        lastValues?: Record<string, number>;
      };
    const at = (s: number) => new Date(Date.UTC(2026, 11, 25, 0, 0, s));

    // First reading: the device had none.
    await devices.recordLastSeen([
      { eurid, at: at(10), values: { temperatureC: 20 } },
    ]);
    expect((await seen()).lastValues).toEqual({ temperatureC: 20 });
    // A newer batch from one pod, then an older one another pod finished later.
    await devices.recordLastSeen([
      { eurid, at: at(20), values: { temperatureC: 22 } },
    ]);
    await devices.recordLastSeen([
      { eurid, at: at(15), values: { temperatureC: 21 } },
    ]);
    const s = await seen();
    expect(s.lastSeenAt).toBe(at(20).toISOString());
    expect(s.lastValues).toEqual({ temperatureC: 22 });
  });

  it('drops the unique index from before soft delete', async () => {
    const devices = app
      .get<Connection>(getConnectionToken())
      .collection('devices');
    const names = (await devices.indexes()).map((i) => i.name);
    expect(names).toContain('eurid_live');
    expect(names).not.toContain('eurid_1');

    // A database from before soft delete: one row per radio ID, and the old index
    // beside the new one. Startup drops the old one.
    await devices.deleteMany({ deletedAt: { $ne: null } });
    await devices.createIndex({ eurid: 1 }, { unique: true, name: 'eurid_1' });
    await app.get(DevicesService).onModuleInit();
    expect((await devices.indexes()).map((i) => i.name)).not.toContain(
      'eurid_1',
    );
  });

  it('rejects requests without a valid key', async () => {
    await request(server()).get('/devices').expect(401);
    await request(server())
      .get('/devices')
      .set('x-api-key', 'nope')
      .expect(401);
    await request(server()).post('/tenants').send({ name: 'x' }).expect(401);
  });

  it('validates request bodies and queries', async () => {
    const http = request(server());
    const { apiKey } = (
      await http.post('/tenants').set(admin).send({ name: 'C' }).expect(201)
    ).body as Tenant;
    await http
      .post('/devices')
      .set('x-api-key', apiKey)
      .send({ eurid: 'XYZ', eep: 'A5-02-05', name: 'x' })
      .expect(400);
    await http
      .post('/devices')
      .set('x-api-key', apiKey)
      .send({ eurid: '0501A2B4', eep: 'A5-02-05', name: 'x', extra: 1 })
      .expect(400);
    await http
      .post('/devices')
      .set('x-api-key', apiKey)
      .send({ eurid: '0501A2B4', eep: 'A5-02-05', name: 'Hall' })
      .expect(201);
    await http
      .get('/devices/0501A2B4/readings?limit=0')
      .set('x-api-key', apiKey)
      .expect(400);
    expect(
      (
        await http
          .get('/devices/0501A2B4/readings')
          .set('x-api-key', apiKey)
          .expect(200)
      ).body,
    ).toEqual([]);
    await http
      .get('/devices/0501A2B4/readings/series?field=co2Ppm')
      .set('x-api-key', apiKey)
      .expect(400);
  });

  it('sends errors in the shape /docs documents', async () => {
    const spec = SwaggerModule.createDocument(app, openApiConfig());
    const schema = spec.components?.schemas?.ErrorResponseDto as {
      properties: Record<string, unknown>;
    };
    const documented = Object.keys(schema.properties).sort();
    const responses = (path: string, method: 'get' | 'post' | 'delete') =>
      Object.keys(spec.paths[path]?.[method]?.responses ?? {});
    for (const code of ['201', '400', '401', '409']) {
      expect(responses('/devices', 'post')).toContain(code);
    }
    for (const code of ['200', '400', '401', '404']) {
      expect(responses('/devices/{eurid}/readings/series', 'get')).toContain(
        code,
      );
    }
    for (const code of ['200', '401', '404', '409', '429']) {
      expect(responses('/devices/{eurid}/restore', 'post')).toContain(code);
    }
    for (const code of ['200', '401', '404']) {
      expect(responses('/tenants/{id}/api-key', 'post')).toContain(code);
    }

    // The real bodies have exactly the documented fields.
    const http = request(server());
    const { apiKey } = (
      await http.post('/tenants').set(admin).send({ name: 'D' }).expect(201)
    ).body as Tenant;
    const key = { 'x-api-key': apiKey };
    const device = { eurid: '0501A2C0', eep: 'A5-02-05', name: 'x' };
    await http.post('/devices').set(key).send(device).expect(201);
    const errors = [
      await http.get('/devices').expect(401),
      await http.post('/tenants').send({ name: 'x' }).expect(401),
      await http.post('/devices').set(key).send({}).expect(400),
      await http.get('/devices/0501FFFF').set(key).expect(404),
      await http.post('/devices').set(key).send(device).expect(409),
      await http
        .post('/tenants/000000000000000000000000/api-key')
        .set(admin)
        .expect(404),
      await http
        .post('/tenants')
        .set(admin)
        .send({ name: 'x'.repeat(20_000) })
        .expect(413),
      await http
        .post('/tenants')
        .set(admin)
        .set('content-type', 'application/json')
        .send('{"name":')
        .expect(400),
    ];
    for (const res of errors) {
      expect(Object.keys(res.body as object).sort()).toEqual(documented);
    }
  });

  it('answers health and readiness', async () => {
    await request(server()).get('/health').expect(200, { status: 'ok' });
    await request(server()).get('/ready').expect(200, { status: 'ok' });
  });

  it('rotates a tenant key: the old one stops working at once', async () => {
    const http = request(server());
    const t = (
      await http.post('/tenants').set(admin).send({ name: 'E' }).expect(201)
    ).body as Tenant;
    await http.get('/devices').set('x-api-key', t.apiKey).expect(200);
    const rotated = (
      await http.post(`/tenants/${t.id}/api-key`).set(admin).expect(200)
    ).body as Tenant & { name: string };
    expect(rotated).toMatchObject({ id: t.id, name: 'E' });
    expect(rotated.apiKey).not.toBe(t.apiKey);
    await http.get('/devices').set('x-api-key', t.apiKey).expect(401);
    await http.get('/devices').set('x-api-key', rotated.apiKey).expect(200);
    await http.post(`/tenants/${t.id}/api-key`).expect(401);
    await http.post('/tenants/not-an-id/api-key').set(admin).expect(404);
  });

  it('pages device lists by name, then radio ID', async () => {
    const http = request(server());
    const { apiKey } = (
      await http.post('/tenants').set(admin).send({ name: 'F' }).expect(201)
    ).body as Tenant;
    const key = { 'x-api-key': apiKey };
    for (const [eurid, name] of [
      ['0501B003', 'b'],
      ['0501B001', 'a'],
      ['0501B002', 'a'],
    ])
      await http
        .post('/devices')
        .set(key)
        .send({ eurid, eep: 'A5-02-05', name })
        .expect(201);
    const page = async (q: string) =>
      (
        (await http.get(`/devices?${q}`).set(key).expect(200)).body as {
          eurid: string;
        }[]
      ).map((d) => d.eurid);
    expect(await page('limit=2')).toEqual(['0501B001', '0501B002']);
    expect(await page('limit=2&offset=2')).toEqual(['0501B003']);
    await http.get('/devices?limit=0').set(key).expect(400);
    await http.get('/devices?limit=1001').set(key).expect(400);
    await http.get('/devices/deleted?offset=-1').set(key).expect(400);
  });

  it('sends security headers and a request id', async () => {
    const res = await request(server()).get('/health').expect(200);
    expect(res.headers['x-powered-by']).toBeUndefined();
    expect(res.headers['x-content-type-options']).toBe('nosniff');
    expect(res.headers['content-security-policy']).toContain(
      "default-src 'none'",
    );
    expect(res.headers['cache-control']).toBe('no-store');
    expect(res.headers['x-request-id']).toMatch(/^[0-9a-f-]{36}$/);
    const echoed = await request(server())
      .get('/health')
      .set('x-request-id', 'client-req.42');
    expect(echoed.headers['x-request-id']).toBe('client-req.42');
    const replaced = await request(server())
      .get('/health')
      .set('x-request-id', 'bad id with spaces');
    expect(replaced.headers['x-request-id']).not.toContain('bad');
    // Swagger UI's pages (not mounted in this test) get a CSP that lets them load.
    const docs = await request(server()).get('/docs/');
    expect(docs.headers['content-security-policy']).toContain(
      "default-src 'self'",
    );
  });

  it('lists radios no tenant has commissioned, until one does', async () => {
    const http = request(server());
    const tenant = (
      await http.post('/tenants').set(admin).send({ name: 'D' }).expect(201)
    ).body as Tenant;
    const processor = app.get(TelegramProcessor);
    const heard = (gw: string, receivedAt: string) =>
      processor.handle(
        gw,
        JSON.stringify({
          senderId: '05C0FFEE',
          rorg: 'A5',
          data: '00000008',
          rssi: -70,
          receivedAt,
        }),
      );
    await heard('gw-1', '2026-12-23T09:00:00.000Z');
    await heard('gw-2', '2026-12-23T09:00:00.000Z');
    await processor.onModuleDestroy(); // writes the sightings now
    await heard('gw-1', '2026-12-23T09:05:00.000Z');
    await processor.onModuleDestroy();

    await http.get('/ingest/discovered').expect(401);
    const list = await http.get('/ingest/discovered').set(admin).expect(200);
    expect(list.body).toEqual([
      {
        eurid: '05C0FFEE',
        rorg: 'A5',
        firstSeenAt: '2026-12-23T09:00:00.000Z',
        lastSeenAt: '2026-12-23T09:05:00.000Z',
        count: 3,
        gatewayId: 'gw-1',
        rssi: -70,
      },
    ]);
    await http
      .post('/devices')
      .set('x-api-key', tenant.apiKey)
      .send({ eurid: '05C0FFEE', eep: 'A5-02-05', name: 'Found' })
      .expect(201);
    expect(
      (await http.get('/ingest/discovered').set(admin).expect(200)).body,
    ).toEqual([]);
  });

  it('another process stops accepting a deleted device at once, and takes a new one', async () => {
    // A second app on the same database stands in for an ingest pod: the delete
    // reaches its cache only through the device_changes collection.
    const other = (
      await Test.createTestingModule({ imports: [AppModule] }).compile()
    ).createNestApplication<NestExpressApplication>({ bodyParser: false });
    await other.init();
    try {
      const http = request(server());
      const tenant = (
        await http.post('/tenants').set(admin).send({ name: 'C' }).expect(201)
      ).body as Tenant;
      const key = { 'x-api-key': tenant.apiKey };
      const ingest = other.get(TelegramProcessor);
      const unknownAfter = async (eurid: string) => {
        const before = ingest.stats.unknownDevice;
        await ingest.handle(
          'gw-1',
          JSON.stringify({ senderId: eurid, rorg: 'A5', data: '00000008' }),
        );
        return ingest.stats.unknownDevice > before;
      };
      // Each change reaches the other process within a tail round trip.
      const eventually = async (check: () => Promise<boolean>) => {
        for (let i = 0; i < 40 && !(await check()); i++)
          await new Promise((r) => setTimeout(r, 50));
        expect(await check()).toBe(true);
      };

      expect(await unknownAfter('05CAC4E0')).toBe(true); // cached as unknown
      await http
        .post('/devices')
        .set(key)
        .send({ eurid: '05CAC4E0', eep: 'A5-02-05', name: 'New' })
        .expect(201);
      await eventually(async () => !(await unknownAfter('05CAC4E0')));
      await http.delete('/devices/05CAC4E0').set(key).expect(204);
      await eventually(() => unknownAfter('05CAC4E0'));
      await http.post('/devices/05CAC4E0/restore').set(key).expect(200);
      await eventually(async () => !(await unknownAfter('05CAC4E0')));
    } finally {
      await other.close();
    }
  });

  it('POSTs a signed webhook when a threshold is crossed and cleared, retrying failures', async () => {
    // The tenant's endpoint: fails the first request, then accepts.
    const received: { headers: Headers; body: string }[] = [];
    const receiver = Bun.serve({
      port: 0,
      hostname: '127.0.0.1',
      fetch: async (req) => {
        received.push({ headers: req.headers, body: await req.text() });
        return new Response(null, {
          status: received.length === 1 ? 500 : 204,
        });
      },
    });
    try {
      const http = request(server());
      const tenant = (
        await http.post('/tenants').set(admin).send({ name: 'W' }).expect(201)
      ).body as Tenant;
      const other = (
        await http.post('/tenants').set(admin).send({ name: 'X' }).expect(201)
      ).body as Tenant;
      const key = { 'x-api-key': tenant.apiKey };
      await http
        .post('/devices')
        .set(key)
        .send({ eurid: '05AC0201', eep: 'A5-09-04', name: 'Room 1 air' })
        .expect(201);
      await http
        .post('/devices')
        .set(key)
        .send({ eurid: '05AC0202', eep: 'A5-02-05', name: 'Room 1 temp' })
        .expect(201);
      const url = `http://127.0.0.1:${receiver.port}/hook`;
      const bad = await http
        .post('/webhooks')
        .set(key)
        .send({
          url,
          field: 'co2Ppm',
          op: '>',
          threshold: 1000,
          deviceId: '05AC0202',
        })
        .expect(400);
      expect((bad.body as { message: string }).message).toContain(
        'A5-02-05 has no co2Ppm',
      );
      const hook = (
        await http
          .post('/webhooks')
          .set(key)
          .send({ url, field: 'co2Ppm', op: '>', threshold: 1000 })
          .expect(201)
      ).body as { id: string; secret: string };
      expect(hook.secret).toStartWith('whsec_');
      const listed = (await http.get('/webhooks').set(key).expect(200))
        .body as Record<string, unknown>[];
      expect(listed).toHaveLength(1);
      expect(listed[0].secret).toBeUndefined();

      // CO2 is DB2 * 10 ppm: 800, 1200 | 1300, 700, in two batches.
      const processor = app.get(TelegramProcessor);
      const co2 = (ppm: number, second: number) =>
        processor.handle(
          'gw-1',
          JSON.stringify({
            senderId: '05AC0201',
            rorg: 'A5',
            data: `64${(ppm / 10).toString(16).padStart(2, '0')}3208`,
            receivedAt: `2026-12-23T10:00:0${second}.000Z`,
          }),
        );
      await Promise.all([co2(800, 0), co2(1200, 1), processor.flush()]);
      await Promise.all([co2(1300, 2), co2(700, 3), processor.flush()]);
      await processor.flush(); // the second batch's check has run
      for (let i = 0; i < 100 && received.length < 3; i++)
        await new Promise((r) => setTimeout(r, 20));

      // crossed (500), then the cleared and the crossed's retry, in either order:
      // deliveries are independent, so a receiver orders them by data.at.
      expect(received).toHaveLength(3);
      const retry = received.findLastIndex(
        (r) =>
          r.headers.get('webhook-id') === received[0].headers.get('webhook-id'),
      );
      expect(retry).toBeGreaterThan(0);
      type Sent = { type: string; data: Record<string, unknown> };
      const bodies = received.map((r) => JSON.parse(r.body) as Sent);
      expect(bodies.map((b) => [b.type, b.data.value]).sort()).toEqual([
        ['threshold.cleared', 700],
        ['threshold.crossed', 1200],
        ['threshold.crossed', 1200],
      ]);
      expect(bodies[0].data).toMatchObject({
        webhookId: hook.id,
        deviceId: '05AC0201',
        field: 'co2Ppm',
        op: '>',
        threshold: 1000,
        at: '2026-12-23T10:00:01.000Z',
      });
      // The retry is the same message: same id, same body.
      expect(received[retry].body).toBe(received[0].body);
      for (const r of received) {
        const expected = signWebhook({
          scheme: 'standard',
          secret: hook.secret,
          payload: r.body,
          id: r.headers.get('webhook-id')!,
          timestamp: new Date(
            Number(r.headers.get('webhook-timestamp')) * 1000,
          ),
        });
        expect(r.headers.get('webhook-signature')).toBe(
          expected.headers['webhook-signature'],
        );
      }

      const log = (
        await http.get(`/webhooks/${hook.id}/deliveries`).set(key).expect(200)
      ).body as {
        type: string;
        status: string;
        attempts: number;
        lastStatus: number;
      }[];
      expect(
        log.map((d) => [d.type, d.status, d.attempts, d.lastStatus]),
      ).toEqual([
        ['threshold.cleared', 'delivered', 1, 204],
        ['threshold.crossed', 'delivered', 2, 204],
      ]);
      await http
        .get(`/webhooks/${hook.id}/deliveries`)
        .set('x-api-key', other.apiKey)
        .expect(404);
      await http
        .delete(`/webhooks/${hook.id}`)
        .set('x-api-key', other.apiKey)
        .expect(404);
      await http.delete(`/webhooks/${hook.id}`).set(key).expect(204);
      expect((await http.get('/webhooks').set(key).expect(200)).body).toEqual(
        [],
      );
    } finally {
      await receiver.stop(true);
    }
  });

  it('queues one crossing when several pods check the same readings at once', async () => {
    const http = request(server());
    const tenant = (
      await http.post('/tenants').set(admin).send({ name: 'Y' }).expect(201)
    ).body as Tenant;
    const hook = (
      await http
        .post('/webhooks')
        .set('x-api-key', tenant.apiKey)
        .send({
          url: 'https://example.invalid/',
          field: 'co2Ppm',
          op: '>',
          threshold: 1000,
        })
        .expect(201)
    ).body as { id: string };
    const webhooks = app.get(WebhooksService);
    const reading = (co2Ppm: number, ts: string) =>
      ({
        ts: new Date(ts),
        meta: {
          tenantId: new mongoose.Types.ObjectId(tenant.id),
          deviceId: '05AC0301',
          eep: 'A5-09-04',
        },
        values: { co2Ppm },
      }) as unknown as Reading;
    const batch = [reading(1500, '2026-12-23T11:00:00.000Z')];
    // Ten "pods" at once, then a late reading older than the crossing.
    await Promise.all(
      Array.from({ length: 10 }, () => webhooks.evaluate(batch)),
    );
    await webhooks.evaluate([reading(500, '2026-12-23T10:59:59.000Z')]);
    const conn = app.get<Connection>(getConnectionToken());
    const queued = await conn
      .collection<{ type: string }>('webhook_deliveries')
      .find({ webhookId: new mongoose.Types.ObjectId(hook.id) })
      .toArray();
    expect(queued.map((d) => d.type)).toEqual(['threshold.crossed']);
    await http
      .delete(`/webhooks/${hook.id}`)
      .set('x-api-key', tenant.apiKey)
      .expect(204);
  });

  it('serves long series from the hourly rollup, with the same numbers', async () => {
    const http = request(server());
    const tenant = (
      await http.post('/tenants').set(admin).send({ name: 'R' }).expect(201)
    ).body as Tenant;
    await http
      .post('/devices')
      .set('x-api-key', tenant.apiKey)
      .send({ eurid: '0A11CE00', eep: 'A5-02-05', name: 'Rolled' })
      .expect(201);
    const device = await app.get(DevicesService).get(tenant.id, '0A11CE00');
    // Four days of a reading every 10 minutes.
    const t0 = Date.parse('2026-12-01T00:00:00.000Z');
    const readings = Array.from({ length: 4 * 144 }, (_, i) => ({
      ts: new Date(t0 + i * 600_000 + 7_000),
      meta: {
        tenantId: device.tenantId,
        deviceId: '0A11CE00',
        eep: 'A5-02-05',
      },
      values: { temperatureC: 20 + (i % 17) / 4 },
    }));
    await app
      .get<Connection>(getConnectionToken())
      .model<Reading>(Reading.name)
      .insertMany(readings);

    const series = async (bucket: string) =>
      (
        await http
          .get('/devices/0A11CE00/readings/series')
          .set('x-api-key', tenant.apiKey)
          .query({
            field: 'temperatureC',
            bucket,
            // Not on the hour, so both ends are partial hours.
            from: '2026-12-01T05:17:00.000Z',
            to: '2026-12-04T22:41:00.000Z',
          })
          .expect(200)
      ).body as { points: unknown[] };
    const rawHourly = await series('1h');
    const rawDaily = await series('1d');
    // Rolled up to 3 December 12:00: the rest of the range still comes from the
    // raw readings.
    const run = await app
      .get(ReadingsRollup)
      .run(Date.parse('2026-12-03T12:30:00.000Z'));
    expect(run?.until).toEqual(new Date('2026-12-03T12:00:00.000Z'));
    expect(await series('1h')).toEqual(rawHourly);
    expect(await series('1d')).toEqual(rawDaily);
    expect(rawHourly.points).toHaveLength(90);
  });

  // Last: it uses up this client's budget (RATE_LIMIT_PER_MIN=300 in e2e-env.ts).
  it('rate limits per client, with Retry-After, but never the probes', async () => {
    const http = request(server());
    let limited: request.Response | undefined;
    for (let i = 0; i < 400 && !limited; i++) {
      const res = await http.get('/devices').set('x-api-key', 'guess');
      if (res.status === 429) limited = res;
      else expect(res.status).toBe(401);
    }
    expect(limited).toBeDefined();
    expect(Number(limited!.headers['retry-after'])).toBeGreaterThan(0);
    expect(Object.keys(limited!.body as object).sort()).toEqual([
      'error',
      'message',
      'statusCode',
    ]);
    await http.get('/health').expect(200);
    await http.get('/ready').expect(200);
  });
});
