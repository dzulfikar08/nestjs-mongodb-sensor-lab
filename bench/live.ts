// Steady live traffic instead of a backlog: gateways publish R telegrams/s from D devices
// for S seconds while the ingest runs. Reports what it costs MongoDB per million readings,
// which is what a cloud bill sees. In landing mode the compaction is included.
//
// node bench/live.ts --mode direct|landing --rate 5000 --devices 10000 --secs 60 [--flush 1000 --batch 500]
import { spawn } from 'node:child_process';
import mongoose from 'mongoose';
import { connect } from 'mqtt';
import { arg, benchUri, containerCpu, env, euridFor, pidCpu, PROFILES, telegramFor } from './lib.ts';

const mode = arg('mode', 'direct');
const rate = Number(arg('rate', '5000'));
const deviceCount = Number(arg('devices', '10000'));
const secs = Number(arg('secs', '60'));
const flush = arg('flush', '1000');
const batch = arg('batch', '500');
const lastSeen = arg('lastseen', '1');
const sort = arg('sort', '1');
const PORT = '3101';
const base = `http://127.0.0.1:${PORT}`;
const admin = { 'x-admin-token': env.ADMIN_TOKEN };
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

const client = await new mongoose.mongo.MongoClient(benchUri).connect();
const db = client.db();
for (const c of ['readings', 'readings_landing', 'devices', 'tenants']) await db.collection(c).drop().catch(() => {});
const tenantId = new mongoose.Types.ObjectId();
await db.collection('devices').insertMany(
  Array.from({ length: deviceCount }, (_, i) => ({ tenantId, eurid: euridFor(i), eep: PROFILES[i % PROFILES.length], name: `bench ${i}` })),
);

const app = spawn('node', ['dist/main.js'], {
  env: { ...process.env, MONGODB_URI: benchUri, PORT, MQTT_CLIENT_ID: '', INGEST_MODE: mode, INGEST_BATCH: batch, INGEST_FLUSH_MS: flush, INGEST_LAST_SEEN: lastSeen, INGEST_SORT: sort, COMPACT_MS: '0' },
  stdio: ['ignore', 'ignore', 'inherit'],
});
const stats = async () => {
  try {
    return (await (await fetch(`${base}/ingest/stats`, { headers: admin })).json()) as Record<string, number>;
  } catch {
    return null;
  }
};
while (!(await stats())) await sleep(200);
await sleep(1000); // let it subscribe

const pub = connect(env.MQTT_URL, { clientId: 'bench-live-gw' });
await new Promise((r) => pub.once('connect', r));
// Warm the device cache so the window measures steady state.
for (let i = 0; i < deviceCount; i++) pub.publish('gateways/gw-1/telegrams', JSON.stringify(telegramFor(euridFor(i), PROFILES[i % PROFILES.length], new Date(), 0.5)), { qos: 0 });
while (((await stats())?.stored ?? 0) < deviceCount) await sleep(200);
await sleep(Number(flush) + 500);

const s0 = (await stats())!;
const c0 = { app: pidCpu(app.pid!), mongo: containerCpu('sensorgrid-mongo-1'), mqtt: containerCpu('sensorgrid-mqtt-1') };
const t0 = performance.now();
let k = 0;
const tickMs = 50;
const perTick = rate / (1000 / tickMs);
while (performance.now() - t0 < secs * 1000) {
  const due = Math.floor(((performance.now() - t0) / 1000) * rate);
  for (; k < due; k++) {
    const i = (k * 7919) % deviceCount; // spread over devices like independent sensors
    pub.publish('gateways/gw-1/telegrams', JSON.stringify(telegramFor(euridFor(i), PROFILES[i % PROFILES.length], new Date(), Math.random())), { qos: 1 });
  }
  await sleep(tickMs);
}
const sent = k;
while (((await stats())!.stored - s0.stored) < sent) await sleep(100);
const window = (performance.now() - t0) / 1000;
const c1 = { app: pidCpu(app.pid!), mongo: containerCpu('sensorgrid-mongo-1'), mqtt: containerCpu('sensorgrid-mqtt-1') };

let compactMongo = 0;
let compactApp = 0;
if (mode === 'landing') {
  const m0 = containerCpu('sensorgrid-mongo-1');
  const a0 = pidCpu(app.pid!);
  await fetch(`${base}/ingest/compact`, { method: 'POST', headers: admin });
  compactMongo = containerCpu('sensorgrid-mongo-1') - m0;
  compactApp = pidCpu(app.pid!) - a0;
}
const ts = (await db.command({ collStats: 'readings' })).timeseries;
const perM = (cpuSecs: number) => +((cpuSecs / sent) * 1e6).toFixed(1);
console.log(
  JSON.stringify({
    test: 'live',
    mode,
    rate,
    devices: deviceCount,
    flushMs: Number(flush),
    batch: Number(batch),
    lastSeen: lastSeen !== '0',
    sorted: sort !== '0',
    sent,
    windowSecs: +window.toFixed(1),
    // CPU seconds per million readings
    mongoCpuSecPerM: perM(c1.mongo - c0.mongo + compactMongo),
    appCpuSecPerM: perM(c1.app - c0.app + compactApp),
    mqttCpuSecPerM: perM(c1.mqtt - c0.mqtt),
    mongoCoresDuringWindow: +((c1.mongo - c0.mongo) / window).toFixed(2),
    isTimeSeries: Boolean(ts),
    avgPerCommit: ts?.avgNumMeasurementsPerCommit,
  }),
);
await pub.endAsync();
app.kill('SIGTERM');
await new Promise((r) => app.once('exit', r));
await client.close();
