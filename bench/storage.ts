// Storage and query cost of 30 days of sensor history in three places:
// a MongoDB time-series collection, a plain MongoDB collection with an index,
// and a ClickHouse MergeTree table. Same generated readings in all three.
//
// docker compose --profile bench up -d clickhouse
// node bench/storage.ts [--devices 1000] [--days 30] [--every 300]
import mongoose from 'mongoose';
import { arg, benchUri, euridFor, PROFILES, summary } from './lib.ts';

const devices = Number(arg('devices', '1000'));
const days = Number(arg('days', '30'));
const every = Number(arg('every', '300')); // seconds between readings per device
const CH = 'http://127.0.0.1:8124/';
const chAuth = { authorization: `Basic ${Buffer.from('bench:bench').toString('base64')}` };

async function ch(sql: string, body?: string): Promise<string> {
  const url = body === undefined ? CH : `${CH}?query=${encodeURIComponent(sql)}`;
  const res = await fetch(url, { method: 'POST', headers: chAuth, body: body ?? sql });
  const text = await res.text();
  if (!res.ok) throw new Error(`clickhouse: ${text}`);
  return text;
}

// Deterministic PRNG so every store gets the same values.
function mulberry32(seed: number) {
  return () => {
    seed |= 0;
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

type Row = {
  ts: Date;
  meta: { tenantId: mongoose.Types.ObjectId; deviceId: string; eep: string };
  values: Record<string, number | boolean>;
  rssi: number;
  gatewayId: string;
};

const tenantId = new mongoose.Types.ObjectId('6b0000000000000000000002');
const end = Date.UTC(2026, 11, 15);
const start = end - days * 86_400_000;
const perDevice = Math.floor((days * 86_400) / every);

// One device's whole history: a slow random walk, quantised like the radio values.
function deviceRows(i: number): Row[] {
  const rnd = mulberry32(i + 1);
  const eep = PROFILES[i % PROFILES.length];
  const deviceId = euridFor(i);
  let temp = 20 + rnd() * 3;
  let hum = 40 + rnd() * 10;
  let co2 = 450;
  const rows: Row[] = [];
  for (let k = 0; k < perDevice; k++) {
    const ts = new Date(start + k * every * 1000 + (i % every) * 1000);
    const hour = ts.getUTCHours() + 7; // WIB-ish office day
    const office = hour % 24 > 8 && hour % 24 < 18;
    temp = Math.min(26, Math.max(18, temp + (rnd() - 0.5) * 0.3));
    hum = Math.min(70, Math.max(30, hum + (rnd() - 0.5)));
    co2 = Math.min(2000, Math.max(400, co2 + (office ? 15 : -15) + (rnd() - 0.5) * 40));
    const values =
      eep === 'A5-09-04'
        ? { humidityPct: Math.round(hum * 2) / 2, co2Ppm: Math.round(co2 / 10) * 10, temperatureC: Math.round(temp * 5) / 5 }
        : eep === 'A5-02-05'
          ? { temperatureC: Math.round(temp * 6.4) / 6.4 }
          : eep === 'A5-07-01'
            ? { supplyV: 4, motion: office && rnd() < 0.5 }
            : { closed: rnd() > 0.1 };
    rows.push({ ts, meta: { tenantId, deviceId, eep }, values, rssi: -50 - Math.floor(rnd() * 40), gatewayId: `gw-${(i % 3) + 1}` });
  }
  return rows;
}

const mongo = await new mongoose.mongo.MongoClient(benchUri).connect();
const db = mongo.db();
const total = devices * perDevice;
console.error(`${devices} devices x ${perDevice} readings = ${total.toLocaleString()} readings`);

// --- load ---
await db.collection('hist_ts').drop().catch(() => {});
await db.collection('hist_plain').drop().catch(() => {});
await db.createCollection('hist_ts', { timeseries: { timeField: 'ts', metaField: 'meta', granularity: 'minutes' } });
await db.createCollection('hist_plain');
await db.collection('hist_plain').createIndex({ 'meta.tenantId': 1, 'meta.deviceId': 1, ts: 1 });
await ch('DROP TABLE IF EXISTS hist');
await ch(`CREATE TABLE hist (
  ts DateTime64(3, 'UTC'),
  tenant_id LowCardinality(String),
  device_id String,
  eep LowCardinality(String),
  humidity_pct Nullable(Float32),
  co2_ppm Nullable(UInt16),
  temperature_c Nullable(Float32),
  supply_v Nullable(Float32),
  motion Nullable(UInt8),
  closed Nullable(UInt8),
  rssi Int16,
  gateway_id LowCardinality(String)
) ENGINE = MergeTree ORDER BY (tenant_id, device_id, ts)`);

const load = { ts: 0, plain: 0, ch: 0 };
for (let i = 0; i < devices; i++) {
  const rows = deviceRows(i); // already in device, time order: the best case for every store
  let t = performance.now();
  for (let j = 0; j < rows.length; j += 1000) await db.collection('hist_ts').insertMany(rows.slice(j, j + 1000), { ordered: false });
  load.ts += performance.now() - t;
  t = performance.now();
  for (let j = 0; j < rows.length; j += 1000) await db.collection('hist_plain').insertMany(rows.slice(j, j + 1000).map((r) => ({ ...r })), { ordered: false });
  load.plain += performance.now() - t;
  const body = rows
    .map((r) =>
      JSON.stringify({
        ts: r.ts.getTime() / 1000,
        tenant_id: String(tenantId),
        device_id: r.meta.deviceId,
        eep: r.meta.eep,
        humidity_pct: r.values.humidityPct ?? null,
        co2_ppm: r.values.co2Ppm ?? null,
        temperature_c: r.values.temperatureC ?? null,
        supply_v: r.values.supplyV ?? null,
        motion: r.values.motion === undefined ? null : Number(r.values.motion),
        closed: r.values.closed === undefined ? null : Number(r.values.closed),
        rssi: r.rssi,
        gateway_id: r.gatewayId,
      }),
    )
    .join('\n');
  t = performance.now();
  await ch('INSERT INTO hist FORMAT JSONEachRow', body);
  load.ch += performance.now() - t;
  if (i % 100 === 99) console.error(`loaded ${i + 1} devices`);
}
await ch('OPTIMIZE TABLE hist FINAL');

// --- storage ---
const mb = (b: number) => +(b / 1024 / 1024).toFixed(1);
const size = async (c: string) => {
  const s = await db.command({ collStats: c });
  return { dataMB: mb(s.storageSize), indexMB: mb(s.totalIndexSize), uncompressedMB: mb(s.size) };
};
const chSize = JSON.parse(
  await ch(
    "SELECT sum(data_compressed_bytes) AS c, sum(data_uncompressed_bytes) AS u, sum(primary_key_bytes_in_memory) AS pk FROM system.parts WHERE table = 'hist' AND active FORMAT JSONEachRow",
  ),
);
const storage = {
  mongoTimeSeries: await size('hist_ts'),
  mongoPlain: await size('hist_plain'),
  clickhouse: { dataMB: mb(Number(chSize.c)), indexMB: mb(Number(chSize.pk)), uncompressedMB: mb(Number(chSize.u)) },
};

// --- queries: median of 7 runs after one warm-up ---
async function time(fn: () => Promise<unknown>) {
  await fn();
  const xs: number[] = [];
  for (let k = 0; k < 7; k++) {
    const t = performance.now();
    await fn();
    xs.push(performance.now() - t);
  }
  const s = summary(xs);
  return { medianMs: +s.median.toFixed(1), minMs: +s.min.toFixed(1), maxMs: +s.max.toFixed(1) };
}

const dev = euridFor(0); // an A5-09-04 device
const from = new Date(end - 30 * 86_400_000);
const to = new Date(end);
const q1 = (c: string) => () =>
  db.collection(c).aggregate([
    { $match: { 'meta.tenantId': tenantId, 'meta.deviceId': dev, ts: { $gte: from, $lt: to } } },
    { $group: { _id: { $dateTrunc: { date: '$ts', unit: 'hour' } }, avg: { $avg: '$values.co2Ppm' }, max: { $max: '$values.co2Ppm' } } },
    { $sort: { _id: 1 } },
  ]).toArray();
const q2 = (c: string) => () =>
  db.collection(c).aggregate([
    { $match: { 'meta.tenantId': tenantId, 'meta.eep': 'A5-09-04', ts: { $gte: from, $lt: to } } },
    { $group: { _id: { d: '$meta.deviceId', day: { $dateTrunc: { date: '$ts', unit: 'day' } } }, avg: { $avg: '$values.co2Ppm' } } },
  ]).toArray();
const q3 = (c: string) => () =>
  db.collection(c).find({ 'meta.tenantId': tenantId, 'meta.deviceId': dev, ts: { $gte: new Date(end - 86_400_000), $lt: to } }).sort({ ts: 1 }).toArray();

const T = String(tenantId);
const chq1 = `SELECT toStartOfHour(ts) h, avg(co2_ppm), max(co2_ppm) FROM hist WHERE tenant_id='${T}' AND device_id='${dev}' AND ts >= '${from.toISOString().slice(0, 19)}' AND ts < '${to.toISOString().slice(0, 19)}' GROUP BY h ORDER BY h FORMAT JSON`;
const chq2 = `SELECT device_id, toStartOfDay(ts) d, avg(co2_ppm) FROM hist WHERE tenant_id='${T}' AND eep='A5-09-04' AND ts >= '${from.toISOString().slice(0, 19)}' AND ts < '${to.toISOString().slice(0, 19)}' GROUP BY device_id, d FORMAT JSON`;
const chq3 = `SELECT * FROM hist WHERE tenant_id='${T}' AND device_id='${dev}' AND ts >= '${new Date(end - 86_400_000).toISOString().slice(0, 19)}' AND ts < '${to.toISOString().slice(0, 19)}' ORDER BY ts FORMAT JSON`;

// Sanity check: the stores must agree before their timings mean anything.
const m1 = (await q1('hist_ts')()) as { _id: Date; avg: number }[];
const c1 = JSON.parse(await ch(chq1)).data as { 'avg(co2_ppm)': number }[];
const p2 = (await q2('hist_plain')()).length;
const agree = m1.length === c1.length && m1.every((r, k) => Math.abs(r.avg - c1[k]['avg(co2_ppm)']) < 1e-6) && p2 === (await q2('hist_ts')()).length;

const queries = {
  'one device, 30 days, hourly': {
    mongoTimeSeries: await time(q1('hist_ts')),
    mongoPlain: await time(q1('hist_plain')),
    clickhouse: await time(() => ch(chq1)),
  },
  'all air-quality devices, 30 days, daily per device': {
    mongoTimeSeries: await time(q2('hist_ts')),
    mongoPlain: await time(q2('hist_plain')),
    clickhouse: await time(() => ch(chq2)),
  },
  'one device, last 24 h, raw rows': {
    mongoTimeSeries: await time(q3('hist_ts')),
    mongoPlain: await time(q3('hist_plain')),
    clickhouse: await time(() => ch(chq3)),
  },
};

console.log(
  JSON.stringify({
    test: 'storage',
    devices,
    days,
    everySec: every,
    readings: total,
    loadSecs: { mongoTimeSeries: +(load.ts / 1000).toFixed(1), mongoPlain: +(load.plain / 1000).toFixed(1), clickhouse: +(load.ch / 1000).toFixed(1) },
    storage,
    resultsAgree: agree,
    queries,
  }),
);
await mongo.close();
