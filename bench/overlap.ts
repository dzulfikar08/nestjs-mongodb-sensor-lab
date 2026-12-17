// Radio telegrams heard by more than one gateway. Each sensor reading is published by
// 1, 2 or 3 gateways (40/40/20 %, a lab assumption), each copy a little later than
// the radio telegram (0-250 ms, also an assumption) and stamped with its own
// receivedAt. Runs live traffic into 1 or 2 ingest instances (an MQTT shared
// subscription) and counts what reached MongoDB.
//
// Truth: a device sends every PERIOD_S seconds, and its copies arrive within 250 ms, so
// a device's stored readings split into one cluster per original wherever the gap
// between them is over 5 s. duplicates = stored - clusters, lost = sent - clusters.
//
// npm run build first. Needs Mongo and Mosquitto from docker-compose.
// node bench/overlap.ts --dedupe none|memory|key [--slot 1000] [--instances 1|2]
//   [--devices 20000] [--period 30] [--secs 90]
import { spawn, type ChildProcess } from 'node:child_process';
import mongoose from 'mongoose';
import { connect, type MqttClient } from 'mqtt';
import { arg, benchUri, containerCpu, env, euridFor, pidCpu, PROFILES, telegramFor } from './lib.ts';

const dedupe = arg('dedupe', 'none');
const slot = arg('slot', dedupe === 'memory' ? '2000' : '1000');
const instances = Number(arg('instances', '1'));
const deviceCount = Number(arg('devices', '20000'));
const periodS = Number(arg('period', '30'));
const secs = Number(arg('secs', '90'));
const JITTER_MS = 250;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

const client = await new mongoose.mongo.MongoClient(benchUri).connect();
const db = client.db();
for (const c of ['readings', 'readings_seen', 'readings_landing', 'devices', 'tenants']) await db.collection(c).drop().catch(() => {});
const tenantId = new mongoose.Types.ObjectId();
await db.collection('tenants').insertOne({ _id: tenantId, name: 'bench', apiKeyHash: 'z'.repeat(64) });
await db.collection('devices').insertMany(
  Array.from({ length: deviceCount }, (_, i) => ({ tenantId, eurid: euridFor(i), eep: PROFILES[i % PROFILES.length], name: `bench ${i}` })),
);

// Ingest instances: clean sessions, all in one share group when there are two.
const ports = Array.from({ length: instances }, (_, k) => 3110 + k);
const apps: ChildProcess[] = ports.map((port) =>
  spawn('node', ['dist/main.js'], {
    env: {
      ...process.env,
      MONGODB_URI: benchUri,
      PORT: String(port),
      MQTT_CLIENT_ID: '',
      MQTT_SHARE_GROUP: instances > 1 ? 'ingest' : '',
      INGEST_DEDUPE: dedupe,
      INGEST_DEDUPE_MS: slot,
      INGEST_MODE: 'direct',
    },
    stdio: ['ignore', 'ignore', 'inherit'],
  }),
);
type Stats = Record<string, number>;
const statsOf = async (port: number): Promise<Stats | null> => {
  try {
    return (await (await fetch(`http://127.0.0.1:${port}/ingest/stats`, { headers: { 'x-admin-token': env.ADMIN_TOKEN } })).json()) as Stats;
  } catch {
    return null;
  }
};
const sum = (all: Stats[], k: string) => all.reduce((a, s) => a + s[k], 0);
while ((await Promise.all(ports.map(statsOf))).some((s) => !s)) await sleep(200);
await sleep(1500); // let them subscribe

const gws: MqttClient[] = await Promise.all(
  [1, 2, 3].map((g) => new Promise<MqttClient>((r) => { const c = connect(env.MQTT_URL, { clientId: `bench-overlap-gw${g}` }); c.once('connect', () => r(c)); })),
);

// Warm the device cache, so lookups don't skew the first seconds: one reading per device,
// from one gateway, two periods before the test. Counted like the rest.
let sent = 0;
let copies = 0;
const sendReading = (i: number, at: number) => {
  const p = Math.random();
  const n = p < 0.4 ? 1 : p < 0.8 ? 2 : 3;
  const first = Math.floor(Math.random() * 3);
  const t = telegramFor(euridFor(i), PROFILES[i % PROFILES.length], new Date(at), Math.random());
  sent++;
  for (let c = 0; c < n; c++) {
    const g = (first + c) % 3;
    const delay = Math.random() * JITTER_MS;
    copies++;
    setTimeout(() => {
      const copy = { ...t, receivedAt: new Date(at + delay).toISOString(), rssi: -55 - Math.round(Math.random() * 35) };
      gws[g].publish(`gateways/gw-${g + 1}/telegrams`, JSON.stringify(copy), { qos: 1 });
    }, delay);
  }
};
const warmAt = Date.now() - 2 * periodS * 1000;
for (let i = 0; i < deviceCount; i++) gws[0].publish(`gateways/gw-1/telegrams`, JSON.stringify(telegramFor(euridFor(i), PROFILES[i % PROFILES.length], new Date(warmAt + i), Math.random())), { qos: 1 });
sent += deviceCount;
copies += deviceCount;
await sleep(5000);

// Live: device i sends at phase (i / devices) of each period.
const cpu0 = { mongo: containerCpu('sensorgrid-mongo-1'), apps: apps.map((a) => pidCpu(a.pid!)) };
const start = Date.now();
let nextDevice = 0;
let period = 0;
while (Date.now() - start < secs * 1000) {
  const due = Math.floor(((Date.now() - start) % (periodS * 1000)) / (periodS * 1000) * deviceCount);
  const p = Math.floor((Date.now() - start) / (periodS * 1000));
  if (p > period) {
    for (; nextDevice < deviceCount; nextDevice++) sendReading(nextDevice, Date.now());
    nextDevice = 0;
    period = p;
  }
  for (; nextDevice < due; nextDevice++) sendReading(nextDevice, Date.now());
  await sleep(10);
}
await sleep(JITTER_MS + 100);

// Wait until every copy is accounted for in the instances' stats.
const deadline = Date.now() + 120_000;
let all: Stats[] = [];
for (;;) {
  all = (await Promise.all(ports.map(statsOf))) as Stats[];
  if (sum(all, 'received') >= copies && sum(all, 'received') === sum(all, 'stored') + sum(all, 'duplicate')) break;
  if (Date.now() > deadline) throw new Error(`timeout: ${JSON.stringify(all)} copies ${copies}`);
  await sleep(200);
}
const elapsed = (Date.now() - start) / 1000;
const mongoCpu = containerCpu('sensorgrid-mongo-1') - cpu0.mongo;
const appCpu = apps.reduce((a, app, k) => a + pidCpu(app.pid!) - cpu0.apps[k], 0);

// Count originals: cluster each device's readings by time.
const rows = await db
  .collection('readings')
  .find({}, { projection: { _id: 0, d: '$meta.deviceId', ts: 1 } })
  .toArray();
const byDevice = new Map<string, number[]>();
for (const r of rows) (byDevice.get(r.d as string) ?? byDevice.set(r.d as string, []).get(r.d as string)!).push((r.ts as Date).getTime());
let clusters = 0;
for (const ts of byDevice.values()) {
  ts.sort((a, b) => a - b);
  clusters += 1 + ts.slice(1).filter((t, k) => t - ts[k] > 5000).length;
}
const stored = rows.length;
const liveReadings = sent - deviceCount;
console.log(
  JSON.stringify({
    test: 'overlap',
    dedupe,
    slotMs: dedupe === 'none' ? undefined : Number(slot),
    instances,
    devices: deviceCount,
    periodS,
    secs,
    sent,
    copies,
    // The warm-up sends one copy per device; these are the live part only.
    liveReadings,
    liveCopiesPerReading: +((copies - deviceCount) / liveReadings).toFixed(3),
    received: sum(all, 'received'),
    droppedAsDuplicate: sum(all, 'duplicate'),
    stored,
    distinct: clusters,
    lost: sent - clusters,
    duplicates: stored - clusters,
    duplicatePctOfLive: +((100 * (stored - clusters)) / liveReadings).toFixed(2),
    // CPU over the live part (and the drain after it), per million readings sent.
    mongoCpuSPerM: +((mongoCpu / liveReadings) * 1e6).toFixed(1),
    appCpuSPerM: +((appCpu / liveReadings) * 1e6).toFixed(1),
    elapsedS: +elapsed.toFixed(1),
  }),
);
await Promise.all(gws.map((g) => g.endAsync()));
for (const a of apps) a.kill('SIGTERM');
await Promise.all(apps.map((a) => new Promise((r) => a.once('exit', r))));
await client.close();
