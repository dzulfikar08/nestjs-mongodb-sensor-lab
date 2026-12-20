// Needs the local Mongo from docker-compose (bun run infra:up). Uses its own database,
// set in test/e2e-env.ts.
import { afterAll, beforeAll, describe, expect, it } from 'bun:test';
import { INestApplication } from '@nestjs/common';
import { getConnectionToken } from '@nestjs/mongoose';
import { Test } from '@nestjs/testing';
import { DocumentBuilder, SwaggerModule } from '@nestjs/swagger';
import mongoose, { type Connection } from 'mongoose';
import request from 'supertest';
import type { App } from 'supertest/types.js';
import { AppModule } from '../src/app.module.js';
import { DevicesService } from '../src/devices/devices.service.js';

describe('tenant isolation (e2e)', () => {
  let app: INestApplication;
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
    app = moduleRef.createNestApplication();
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
    const spec = SwaggerModule.createDocument(
      app,
      new DocumentBuilder().build(),
    );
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
    for (const code of ['200', '401', '404', '409']) {
      expect(responses('/devices/{eurid}/restore', 'post')).toContain(code);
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
    ];
    for (const res of errors) {
      expect(Object.keys(res.body as object).sort()).toEqual(documented);
    }
  });

  it('answers health and readiness', async () => {
    await request(server()).get('/health').expect(200, { status: 'ok' });
    await request(server()).get('/ready').expect(200, { status: 'ok' });
  });
});
