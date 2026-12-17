// Needs the local Mongo from docker-compose (npm run infra:up). Uses its own database,
// set in vitest.config.e2e.ts.
import { INestApplication } from '@nestjs/common';
import { getConnectionToken } from '@nestjs/mongoose';
import { Test } from '@nestjs/testing';
import mongoose, { type Connection } from 'mongoose';
import request from 'supertest';
import { AppModule } from '../src/app.module.js';

describe('tenant isolation (e2e)', () => {
  let app: INestApplication;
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
    const http = request(app.getHttpServer());
    const a = (
      await http.post('/tenants').set(admin).send({ name: 'A' }).expect(201)
    ).body;
    const b = (
      await http.post('/tenants').set(admin).send({ name: 'B' }).expect(201)
    ).body;

    await http
      .post('/devices')
      .set('x-api-key', a.apiKey)
      .send({ eurid: '0501a2b3', eep: 'A5-02-05', name: 'Lobby' })
      .expect(201);

    const own = (
      await http.get('/devices/0501A2B3').set('x-api-key', a.apiKey).expect(200)
    ).body;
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

  it('rejects requests without a valid key', async () => {
    await request(app.getHttpServer()).get('/devices').expect(401);
    await request(app.getHttpServer())
      .get('/devices')
      .set('x-api-key', 'nope')
      .expect(401);
    await request(app.getHttpServer())
      .post('/tenants')
      .send({ name: 'x' })
      .expect(401);
  });

  it('validates request bodies and queries', async () => {
    const http = request(app.getHttpServer());
    const { apiKey } = (
      await http.post('/tenants').set(admin).send({ name: 'C' }).expect(201)
    ).body;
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

  it('answers health and readiness', async () => {
    await request(app.getHttpServer())
      .get('/health')
      .expect(200, { status: 'ok' });
    await request(app.getHttpServer())
      .get('/ready')
      .expect(200, { status: 'ok' });
  });
});
