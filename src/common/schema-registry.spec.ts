import { afterAll, describe, expect, it } from 'bun:test';
import type avro from 'avsc';
import type { ReadingEvent } from '@/ingest/readings-publisher.js';
import {
  AvroCodec,
  codecFor,
  JsonCodec,
  SchemaRegistry,
  schemas,
  type Registry,
} from './schema-registry.js';

// In memory: ids from 1, one per distinct schema.
class FakeRegistry implements Registry {
  readonly byId = new Map<number, string>();
  registered: string[] = [];
  down = false;

  register(subject: string, schema: avro.Schema) {
    if (this.down) return Promise.reject(new Error('registry down'));
    this.registered.push(subject);
    const text = JSON.stringify(schema);
    for (const [id, s] of this.byId) if (s === text) return Promise.resolve(id);
    this.byId.set(this.byId.size + 1, text);
    return Promise.resolve(this.byId.size);
  }

  schema(id: number) {
    if (this.down) return Promise.reject(new Error('registry down'));
    return Promise.resolve(this.byId.get(id) ?? null);
  }
}

const reading: ReadingEvent = {
  id: '0581A3F2|1|t14.9',
  tenantId: '6b28881c49225d5fa7e751a7',
  deviceId: '0581A3F2',
  eep: 'A5-02-05',
  room: 'Floor 1',
  ts: 1_798_016_927_550,
  values: { temperatureC: 14.9, count: 3, open: true },
  gatewayId: 'gw-1',
  rssi: -71,
};

describe('Avro with a schema registry', () => {
  it('writes the wire format and reads it back', async () => {
    const registry = new FakeRegistry();
    const codec = new AvroCodec<ReadingEvent>(
      registry,
      'sensorgrid.readings-value',
      schemas.reading,
    );
    const data = await codec.encode(reading);
    expect(data[0]).toBe(0);
    expect(data.readInt32BE(1)).toBe(1);
    expect(await codec.decode(data)).toEqual(reading);
    // Registered once, under the topic's subject.
    await codec.encode(reading);
    expect(registry.registered).toEqual(['sensorgrid.readings-value']);
  });

  it('fills what a reading leaves out with the defaults', async () => {
    const codec = new AvroCodec<ReadingEvent>(
      new FakeRegistry(),
      's',
      schemas.reading,
    );
    const { gatewayId: _g, rssi: _r, ...bare } = reading;
    expect(await codec.decode(await codec.encode(bare))).toEqual({
      ...bare,
      gatewayId: null,
      rssi: null,
    });
  });

  it('reads what an older or newer writer wrote (schema resolution)', async () => {
    const registry = new FakeRegistry();
    const reader = new AvroCodec<ReadingEvent>(registry, 's', schemas.reading);
    const base = schemas.reading as { fields: object[] };
    const newer = new AvroCodec<Record<string, unknown>>(registry, 's', {
      ...base,
      fields: [...base.fields, { name: 'battery', type: 'double' }],
    } as avro.Schema);
    const data = await newer.encode({ ...reading, battery: 2.9 });
    expect(data.readInt32BE(1)).toBe(1);
    expect(await reader.decode(data)).toEqual(reading);
  });

  it("skips what it can't read, and throws while the registry is down", async () => {
    const registry = new FakeRegistry();
    const codec = new AvroCodec<ReadingEvent>(registry, 's', schemas.reading);
    expect(await codec.decode(Buffer.from('not avro'))).toBeNull();
    // JSON from before the switch to the registry is still read.
    expect(await codec.decode(Buffer.from('{"id":"x"}'))).toEqual({
      id: 'x',
    } as unknown as ReadingEvent);
    const unknown = Buffer.alloc(9);
    unknown.writeInt32BE(42, 1);
    expect(await codec.decode(unknown)).toBeNull();
    const data = await codec.encode(reading);
    expect(await codec.decode(data.subarray(0, 8))).toBeNull();

    const fresh = new AvroCodec<ReadingEvent>(registry, 's', schemas.reading);
    registry.down = true;
    await expect(fresh.decode(data)).rejects.toThrow('registry down');
    await expect(fresh.encode(reading)).rejects.toThrow('registry down');
    registry.down = false;
    expect(await fresh.decode(data)).toEqual(reading);
    expect((await fresh.encode(reading)).readInt32BE(1)).toBe(1);
  });

  it('is JSON without a registry', async () => {
    const codec = codecFor<ReadingEvent>(
      { schemaRegistry: undefined } as never,
      't',
      schemas.reading,
    );
    expect(codec).toBeInstanceOf(JsonCodec);
    const data = await codec.encode(reading);
    expect(JSON.parse(data.toString())).toEqual(reading);
    expect(await codec.decode(Buffer.from('not json'))).toBeNull();
  });
});

describe('the registry client', () => {
  const calls: {
    method: string;
    path: string;
    auth: string | null;
    body: string;
  }[] = [];
  const server = Bun.serve({
    port: 0,
    async fetch(req) {
      const path = new URL(req.url).pathname;
      calls.push({
        method: req.method,
        path,
        auth: req.headers.get('authorization'),
        body: await req.text(),
      });
      if (path === '/subjects/ok-value/versions')
        return Response.json({ id: 7 });
      if (path === '/subjects/bad-value/versions')
        return Response.json(
          { error_code: 409, message: 'Incompatible schema' },
          { status: 409 },
        );
      if (path === '/schemas/ids/7')
        return Response.json({ schema: '"string"' });
      if (path === '/schemas/ids/8')
        return new Response('oops', { status: 500 });
      return Response.json({ error_code: 40403 }, { status: 404 });
    },
  });
  afterAll(() => server.stop());
  const registry = new SchemaRegistry({
    url: `http://localhost:${server.port}`,
    username: 'ingest',
    password: 'pw',
    caFile: undefined,
  });

  it('registers as its user and reports a refusal', async () => {
    expect(await registry.register('ok-value', 'string')).toBe(7);
    expect(calls[0]).toEqual({
      method: 'POST',
      path: '/subjects/ok-value/versions',
      auth: `Basic ${Buffer.from('ingest:pw').toString('base64')}`,
      body: JSON.stringify({ schema: '"string"' }),
    });
    await expect(registry.register('bad-value', 'string')).rejects.toThrow(
      'schema registry refused bad-value: 409 Incompatible schema',
    );
  });

  it('fetches a schema once, and tells unknown ids from errors', async () => {
    expect(await registry.schema(7)).toBe('"string"');
    expect(await registry.schema(7)).toBe('"string"');
    expect(calls.filter((c) => c.path === '/schemas/ids/7')).toHaveLength(1);
    expect(await registry.schema(9)).toBeNull();
    await expect(registry.schema(8)).rejects.toThrow('schema 8: 500');
  });
});
