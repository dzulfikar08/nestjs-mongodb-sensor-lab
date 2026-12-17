// What a crash costs: queue N telegrams for the ingest's persistent session, start the
// ingest, kill -9 it part way through, start it again, and count what reached MongoDB.
// Every telegram has its own (device, time), so lost = total - distinct and
// duplicates = stored - distinct.
//
// npm run build first. Needs Mongo and Mosquitto from docker-compose.
// node bench/crash.ts --ack receipt|after-write [--kill 0.5] [--total 200000] [--devices 1000] [--batch 500] [--flush 1000]
// --kill 0.5 kills it once half is stored; --kill 0 runs without a crash (to time the drain).
import { spawn, type ChildProcess } from 'node:child_process';
import { readFileSync } from 'node:fs';
import mongoose from 'mongoose';
import { connect } from 'mqtt';
import { arg, benchUri, env, euridFor, PROFILES, telegramFor } from './lib.ts';

const ack = arg('ack', 'receipt');
const killAt = Number(arg('kill', '0.5'));
const total = Number(arg('total', '200000'));
const deviceCount = Number(arg('devices', '1000'));
const batch = arg('batch', '500');
const flush = arg('flush', '1000');
const PORT = '3102';
const CLIENT_ID = 'bench-crash';
const base = `http://127.0.0.1:${PORT}`;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const inflight = Number(/^max_inflight_messages (\d+)/m.exec(readFileSync(new URL('../infra/mosquitto.conf', import.meta.url), 'utf8'))?.[1] ?? 20);

const client = await new mongoose.mongo.MongoClient(benchUri).connect();
const db = client.db();
for (const c of ['readings', 'readings_landing', 'devices', 'tenants']) await db.collection(c).drop().catch(() => {});
const tenantId = new mongoose.Types.ObjectId();
await db.collection('tenants').insertOne({ _id: tenantId, name: 'bench', apiKeyHash: 'y'.repeat(64) });
await db.collection('devices').insertMany(
  Array.from({ length: deviceCount }, (_, i) => ({ tenantId, eurid: euridFor(i), eep: PROFILES[i % PROFILES.length], name: `bench ${i}` })),
);

// A fresh persistent session (see drain.ts for why it is wiped first).
const wipe = connect(env.MQTT_URL, { clientId: CLIENT_ID, clean: true });
await new Promise((r) => wipe.once('connect', r));
await wipe.endAsync();
const prime = connect(env.MQTT_URL, { clientId: CLIENT_ID, clean: false });
await new Promise((r) => prime.once('connect', r));
await prime.subscribeAsync('gateways/+/telegrams', { qos: 1 });
await prime.endAsync();

// The backlog: every telegram has a unique (device, receivedAt).
const t0 = Date.now() - Math.ceil(total / deviceCount) * 60_000;
const pub = connect(env.MQTT_URL, { clientId: 'bench-crash-gw' });
await new Promise((r) => pub.once('connect', r));
const window = new Set<Promise<unknown>>();
for (let k = 0; k < total; k++) {
  const i = k % deviceCount;
  const at = new Date(t0 + Math.floor(k / deviceCount) * 60_000 + i * 50);
  const p = pub.publishAsync('gateways/gw-1/telegrams', JSON.stringify(telegramFor(euridFor(i), PROFILES[i % PROFILES.length], at, Math.random())), { qos: 1 });
  window.add(p);
  void p.finally(() => window.delete(p));
  if (window.size >= 2000) await Promise.race(window);
}
await Promise.all(window);
await pub.endAsync();

const startApp = () =>
  spawn('node', ['dist/main.js'], {
    env: {
      ...process.env,
      MONGODB_URI: benchUri,
      PORT,
      MQTT_CLIENT_ID: CLIENT_ID,
      INGEST_ACK: ack,
      INGEST_BATCH: batch,
      INGEST_FLUSH_MS: flush,
      INGEST_MODE: 'direct',
    },
    stdio: ['ignore', 'ignore', 'inherit'],
  });
type Stats = Record<string, number>;
const stats = async (): Promise<Stats | null> => {
  try {
    return (await (await fetch(`${base}/ingest/stats`, { headers: { 'x-admin-token': env.ADMIN_TOKEN } })).json()) as Stats;
  } catch {
    return null;
  }
};
const count = () => db.collection('readings').countDocuments();

// Waits until nothing new arrives for `quietMs`, then returns the app's stats.
async function settle(app: ChildProcess, quietMs: number, deadlineMs = 20 * 60_000) {
  const deadline = Date.now() + deadlineMs;
  let last = -1;
  let since = Date.now();
  for (;;) {
    const s = await stats();
    const n = s ? s.received + s.stored : -1;
    if (n !== last) [last, since] = [n, Date.now()];
    else if (s && s.received > 0 && s.received === s.stored && Date.now() - since > quietMs) return s;
    if (Date.now() > deadline) throw new Error(`no progress: ${JSON.stringify(s)}`);
    if (app.exitCode !== null) throw new Error('app exited');
    await sleep(100);
  }
}

const result: Record<string, unknown> = { test: 'crash', ack, total, devices: deviceCount, batch: Number(batch), flushMs: Number(flush), brokerInflight: inflight, kill: killAt };

// Run 1: kill -9 once the ingest has stored the given share of the backlog.
let app = startApp();
if (killAt > 0) {
  for (;;) {
    const s = await stats();
    if (s && s.stored >= killAt * total) {
      app.kill('SIGKILL');
      result.atKill = { received: s.received, stored: s.stored, inMongo: await count() };
      break;
    }
    if (app.exitCode !== null) throw new Error('app exited before the kill');
    await sleep(5);
  }
  await new Promise((r) => (app.exitCode !== null ? r(null) : app.once('exit', r)));
  result.inMongoAfterKill = await count();
  app = startApp();
}

// Run 2 (or the only run): drain what the broker still has.
const s = await settle(app, 4000);
result.secondRun = { received: s.received, stored: s.stored };
const secs = (s.lastFlushAt - s.firstReceivedAt) / 1000;
result.secs = +secs.toFixed(2);
result.perSec = Math.round(s.stored / secs);

const stored = await count();
const [{ n: distinct }] = await db
  .collection('readings')
  .aggregate<{ n: number }>([{ $group: { _id: { d: '$meta.deviceId', t: '$ts' } } }, { $count: 'n' }], { allowDiskUse: true })
  .toArray();
Object.assign(result, { stored, distinct, lost: total - distinct, duplicates: stored - distinct });
console.log(JSON.stringify(result));

app.kill('SIGTERM');
await new Promise((r) => app.once('exit', r));
await client.close();
