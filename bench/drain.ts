// End-to-end backlog drain, like the OEE lab's test: with the ingest stopped, queue
// N telegrams in the broker (a persistent MQTT session), start the NestJS ingest,
// and time how long it takes to decode and store all of them.
//
// npm run build first. Needs Mongo and Mosquitto from docker-compose.
// node bench/drain.ts --mode direct|landing --total 200000 --devices 1000 [--batch 500]
import { spawn } from 'node:child_process';
import mongoose from 'mongoose';
import { connect } from 'mqtt';
import { arg, benchUri, containerCpu, env, euridFor, pidCpu, PROFILES, telegramFor } from './lib.ts';

const mode = arg('mode', 'direct');
const total = Number(arg('total', '200000'));
const deviceCount = Number(arg('devices', '1000'));
const batch = arg('batch', '500');
const sort = arg('sort', '1');
const PORT = '3100';
const CLIENT_ID = 'bench-ingest';
const base = `http://127.0.0.1:${PORT}`;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// 1. A clean database with one tenant and its devices (written directly, not via the API).
const client = await new mongoose.mongo.MongoClient(benchUri).connect();
const db = client.db();
for (const c of ['readings', 'readings_landing', 'devices', 'tenants']) await db.collection(c).drop().catch(() => {});
const tenantId = new mongoose.Types.ObjectId();
await db.collection('tenants').insertOne({ _id: tenantId, name: 'bench', apiKeyHash: 'x'.repeat(64) });
await db.collection('devices').insertMany(
  Array.from({ length: deviceCount }, (_, i) => ({
    tenantId,
    eurid: euridFor(i),
    eep: PROFILES[i % PROFILES.length],
    name: `bench ${i}`,
  })),
);

// 2. Register the ingest's persistent session, then go away so the broker queues for it.
// Clear any old session first: while it was offline, the broker kept queueing every
// telegram published since (other benchmarks included) for it.
const wipe = connect(env.MQTT_URL, { clientId: CLIENT_ID, clean: true });
await new Promise((r) => wipe.once('connect', r));
await wipe.endAsync();
const prime = connect(env.MQTT_URL, { clientId: CLIENT_ID, clean: false });
await new Promise((r) => prime.once('connect', r));
await prime.subscribeAsync('gateways/+/telegrams', { qos: 1 });
await prime.endAsync();

// 3. Queue the backlog: readings every 60 s per device, interleaved across devices in time order.
const t0 = Date.now() - Math.ceil(total / deviceCount) * 60_000;
const pubs = await Promise.all(
  [0, 1, 2, 3].map((g) => connect(env.MQTT_URL, { clientId: `bench-gw-${g}` })).map((c) => new Promise<typeof c>((r) => c.once('connect', () => r(c)))),
);
const pubStart = performance.now();
const WINDOW = 2000;
let next = 0;
await Promise.all(
  pubs.map(async (c, g) => {
    const inflight = new Set<Promise<unknown>>();
    for (;;) {
      const k = next++;
      if (k >= total) break;
      const i = k % deviceCount;
      const at = new Date(t0 + Math.floor(k / deviceCount) * 60_000 + i * 50);
      const p = c.publishAsync(`gateways/gw-${g}/telegrams`, JSON.stringify(telegramFor(euridFor(i), PROFILES[i % PROFILES.length], at, Math.random())), { qos: 1 });
      inflight.add(p);
      void p.finally(() => inflight.delete(p));
      if (inflight.size >= WINDOW) await Promise.race(inflight);
    }
    await Promise.all(inflight);
  }),
);
const pubSecs = (performance.now() - pubStart) / 1000;
await Promise.all(pubs.map((c) => c.endAsync()));

// 4. Start the ingest and wait until every telegram is accounted for.
const app = spawn('node', ['dist/main.js'], {
  env: { ...process.env, MONGODB_URI: benchUri, PORT, MQTT_CLIENT_ID: CLIENT_ID, INGEST_MODE: mode, INGEST_BATCH: batch, INGEST_SORT: sort, COMPACT_MS: '0' },
  stdio: ['ignore', 'ignore', 'inherit'],
});
const admin = { 'x-admin-token': env.ADMIN_TOKEN };
type Stats = Record<string, number>;
const stats = async (): Promise<Stats | null> => {
  try {
    return (await (await fetch(`${base}/ingest/stats`, { headers: admin })).json()) as Stats;
  } catch {
    return null;
  }
};
let s: Stats | null = null;
let cpu0: { app: number; mongo: number; mqtt: number } | null = null;
const deadline = Date.now() + 15 * 60_000;
for (;;) {
  s = await stats();
  if (s && s.received > 0 && !cpu0) cpu0 = { app: pidCpu(app.pid!), mongo: containerCpu('sensorgrid-mongo-1'), mqtt: containerCpu('sensorgrid-mqtt-1') };
  if (s && s.stored + s.teachIn + s.unknownDevice + s.invalid >= total && s.lastFlushAt) break;
  if (Date.now() > deadline) throw new Error(`timeout: ${JSON.stringify(s)}`);
  await sleep(100);
}
const end = { app: pidCpu(app.pid!), mongo: containerCpu('sensorgrid-mongo-1'), mqtt: containerCpu('sensorgrid-mqtt-1') };
if (s.received !== total) throw new Error(`received ${s.received}, expected ${total}: stale queued messages?`);
const secs = (s.lastFlushAt - s.firstReceivedAt) / 1000;
const stored = (await db.collection(mode === 'landing' ? 'readings_landing' : 'readings').countDocuments()) as number;

const result: Record<string, unknown> = {
  test: 'drain',
  mode,
  total,
  devices: deviceCount,
  batch: Number(batch),
  sorted: sort !== '0',
  publishPerSec: Math.round(total / pubSecs),
  secs: +secs.toFixed(2),
  perSec: Math.round(total / secs),
  stored,
  stats: { stored: s.stored, unknown: s.unknownDevice, invalid: s.invalid, teachIn: s.teachIn, received: s.received },
  // CPU is sampled from when the first telegram arrived; slightly over-counts by the 100 ms poll.
  appCores: +((end.app - cpu0!.app) / secs).toFixed(2),
  mongoCores: +((end.mongo - cpu0!.mongo) / secs).toFixed(2),
  mqttCores: +((end.mqtt - cpu0!.mqtt) / secs).toFixed(2),
};

// 5. Landing mode: time the compaction into the time series as well.
if (mode === 'landing') {
  const m0 = containerCpu('sensorgrid-mongo-1');
  const a0 = pidCpu(app.pid!);
  const c = (await (await fetch(`${base}/ingest/compact`, { method: 'POST', headers: admin })).json()) as { moved: number; secs: number };
  result.compactSecs = c.secs;
  result.compactPerSec = Math.round(c.moved / c.secs);
  result.compactMongoCores = +((containerCpu('sensorgrid-mongo-1') - m0) / c.secs).toFixed(2);
  result.compactAppCores = +((pidCpu(app.pid!) - a0) / c.secs).toFixed(2);
  result.inTimeSeries = await db.collection('readings').countDocuments();
}
const ts = (await db.command({ collStats: 'readings' })).timeseries;
result.isTimeSeries = Boolean(ts);
if (stored !== total) throw new Error(`stored ${stored} of ${total}`);
result.avgPerCommit = ts?.avgNumMeasurementsPerCommit;
console.log(JSON.stringify(result));

app.kill('SIGTERM');
await new Promise((r) => app.once('exit', r));
await client.close();
