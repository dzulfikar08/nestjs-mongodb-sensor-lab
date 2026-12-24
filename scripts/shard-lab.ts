// README exercise 8: which shard key for `readings`? Runs against the cluster in
// infra/sharding/compose.yml (mongos on 27030, shards on 27031..27033), never the dev DB.
// Usage: bun scripts/shard-lab.ts [key ...]   keys: ts, tenantDevice, hashedDevice
//
// For each shard key it creates the readings time-series collection, sharded, in its own
// database, then:
// 1. history: 3 days of readings (1,000 devices of 10 tenants, one every 5 min), so the
//    balancer has data to split and spread (chunk size is set to 1 MB for this);
// 2. waits until the balancer calls the collection balanced;
// 3. live: 60 rounds of one reading per device at the current time, the way the ingest
//    writes, and counts on each shard directly where those readings landed;
// 4. explains the app's queries through mongos to see how many shards each one asks.
import { mongo, Types } from 'mongoose';

const MONGOS = process.env.SHARD_LAB_MONGOS ?? 'mongodb://127.0.0.1:27030';
const SHARDS = ['27031', '27032', '27033'].map((p) => ({
  name: `shard${Number(p) - 27030}`,
  uri: `mongodb://127.0.0.1:${p}/?directConnection=true`,
}));
const KEYS: Record<string, Record<string, 1 | 'hashed'>> = {
  ts: { ts: 1 },
  tenantDevice: { 'meta.tenantId': 1, 'meta.deviceId': 1 },
  hashedDevice: { 'meta.deviceId': 'hashed' },
};
const TENANTS = 10;
const PER_TENANT = 100;
const HISTORY_H = 72;
const STEP_MS = 5 * 60_000;
const LIVE_ROUNDS = 60;

type Reading = {
  ts: Date;
  meta: { tenantId: Types.ObjectId; deviceId: string; eep: string };
  values: { co2Ppm: number; tempC: number; humidityPct: number };
};

// Tenants sign up one after another, so their ObjectIds grow. Each tenant's radios come
// from one delivery: a block of consecutive EURIDs, like the lab's demo devices.
const devices = Array.from({ length: TENANTS }, (_, t) => {
  const tenantId = new Types.ObjectId();
  const base = 0xa48c0000 + t * 0x10000;
  return Array.from({ length: PER_TENANT }, (_, d) => ({
    tenantId,
    deviceId: (base + d * 4).toString(16).toUpperCase(),
  }));
}).flat();

const reading = (d: (typeof devices)[number], ts: Date): Reading => ({
  ts,
  meta: { tenantId: d.tenantId, deviceId: d.deviceId, eep: 'A5-09-04' },
  values: {
    co2Ppm: 450 + Math.round(Math.random() * 700),
    tempC: 21 + Math.random() * 2,
    humidityPct: 40 + Math.random() * 10,
  },
});

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function run(client: mongo.MongoClient, name: string) {
  const key = KEYS[name];
  const dbName = `shardlab_${name}`;
  const db = client.db(dbName);
  await db.dropDatabase();
  await client.db('admin').command({ enableSharding: dbName });
  await client.db('admin').command({
    shardCollection: `${dbName}.readings`,
    key,
    timeseries: { timeField: 'ts', metaField: 'meta', granularity: 'seconds' },
  });
  // The app's own index, so the explains below match production.
  await db
    .collection('readings')
    .createIndex({ 'meta.tenantId': 1, 'meta.deviceId': 1, ts: -1 });
  const readings = db.collection<Reading>('readings');

  // 1. History, in device order (the way a backfill would arrive).
  const liveStart = Date.now();
  const histStart = liveStart - HISTORY_H * 3600_000;
  let t0 = performance.now();
  let batch: Reading[] = [];
  for (const d of devices) {
    for (let ts = histStart; ts < liveStart - 60_000; ts += STEP_MS) {
      batch.push(reading(d, new Date(ts)));
      if (batch.length === 10_000) {
        await readings.insertMany(batch, { ordered: false });
        batch = [];
      }
    }
  }
  if (batch.length) await readings.insertMany(batch, { ordered: false });
  const histCount = await readings.countDocuments({});
  console.log(
    `[${name}] history: ${histCount} readings in ${((performance.now() - t0) / 1000).toFixed(1)} s`,
  );

  // 2. Let the balancer spread it.
  t0 = performance.now();
  let compliant = false;
  for (let i = 0; i < 120 && !compliant; i++) {
    await sleep(5000);
    const s = await client.db('admin').command({
      balancerCollectionStatus: `${dbName}.system.buckets.readings`,
    });
    compliant = s.balancerCompliant as boolean;
  }
  console.log(
    `[${name}] balancer ${compliant ? 'done' : 'still moving'} after ${((performance.now() - t0) / 1000).toFixed(0)} s`,
  );

  // 3. Live: one reading per device per round, timestamped now. The balancer is paused so
  // nothing moves while we count. Each shard's insert counter (serverStatus opcounters,
  // one per measurement) says where the live readings went. Counting documents on a shard
  // directly would also count the copies a migration leaves behind until the range
  // deleter removes them (15 min later by default).
  await client.db('admin').command({ balancerStop: 1 });
  const shardClients = await Promise.all(
    SHARDS.map((s) => mongo.MongoClient.connect(s.uri)),
  );
  const inserts = () =>
    Promise.all(
      shardClients.map(async (c) => {
        const st = await c.db('admin').command({ serverStatus: 1 });
        return Number((st.opcounters as { insert: number }).insert);
      }),
    );
  const before = await inserts();
  t0 = performance.now();
  for (let r = 0; r < LIVE_ROUNDS; r++) {
    const now = new Date();
    await readings.insertMany(
      devices.map((d) => reading(d, now)),
      { ordered: false },
    );
  }
  const liveSecs = (performance.now() - t0) / 1000;
  const live = LIVE_ROUNDS * devices.length;
  const after = await inserts();
  await Promise.all(shardClients.map((c) => c.close()));
  await client.db('admin').command({ balancerStart: 1 });

  // Buckets each shard owns (orphans excluded), after the history and the live rounds.
  const dist = await client
    .db('admin')
    .aggregate<{ shards: { shardName: string; numOwnedDocuments: number }[] }>([
      { $shardedDataDistribution: {} },
      { $match: { ns: `${dbName}.system.buckets.readings` } },
    ])
    .toArray();
  const perShard = Object.fromEntries(
    SHARDS.map((s, i) => [
      s.name,
      {
        buckets:
          dist[0]?.shards.find((x) => x.shardName === s.name)
            ?.numOwnedDocuments ?? 0,
        liveInserts: after[i] - before[i],
      },
    ]),
  );

  // 4. Which shards does each of the app's queries ask?
  const d = devices[123];
  const one = { 'meta.tenantId': d.tenantId, 'meta.deviceId': d.deviceId };
  const day = new Date(Date.now() - 86_400_000);
  const shardsAsked = (e: mongo.Document): number => {
    const found = new Set<string>();
    const walk = (x: unknown) => {
      if (!x || typeof x !== 'object') return;
      for (const [k, v] of Object.entries(x) as [string, unknown][]) {
        if (k === 'shards' && v && typeof v === 'object')
          (Array.isArray(v) ? (v as unknown[]) : Object.keys(v)).forEach(
            (s: unknown) =>
              found.add(
                typeof s === 'string'
                  ? s
                  : String((s as { shardName?: string }).shardName),
              ),
          );
        else if (k === 'shardName' && typeof v === 'string') found.add(v);
        else walk(v);
      }
    };
    walk(e);
    return found.size;
  };
  const latest = await readings
    .find(one)
    .sort({ ts: -1 })
    .limit(10)
    .explain('queryPlanner');
  const series = await readings
    .aggregate([
      { $match: { ...one, ts: { $gte: day } } },
      { $group: { _id: null, n: { $sum: 1 } } },
    ])
    .explain('queryPlanner');
  const tenant = await readings
    .aggregate([
      { $match: { 'meta.tenantId': d.tenantId, ts: { $gte: day } } },
      { $group: { _id: '$meta.deviceId', n: { $sum: 1 } } },
    ])
    .explain('queryPlanner');
  const hour = await readings
    .aggregate([
      { $match: { ts: { $gte: new Date(Date.now() - 3600_000) } } },
      { $group: { _id: '$meta.deviceId', n: { $sum: 1 } } },
    ])
    .explain('queryPlanner');

  const chunks = await client
    .db('config')
    .collection('chunks')
    .aggregate<{ _id: string; n: number }>([
      {
        $lookup: {
          from: 'collections',
          localField: 'uuid',
          foreignField: 'uuid',
          as: 'c',
        },
      },
      { $match: { 'c._id': { $regex: `^${dbName}\\.` } } },
      { $group: { _id: '$shard', n: { $sum: 1 } } },
      { $sort: { _id: 1 } },
    ])
    .toArray();

  const result = {
    key: name,
    shardKey: key,
    chunks: Object.fromEntries(chunks.map((c) => [c._id, c.n])),
    perShard,
    live: { readings: live, perSecond: Math.round(live / liveSecs) },
    shardsAsked: {
      latestOneDevice: shardsAsked(latest),
      seriesOneDevice: shardsAsked(series),
      oneTenantAllDevices: shardsAsked(tenant),
      lastHourAllTenants: shardsAsked(hour),
    },
  };
  console.log(JSON.stringify(result));
  return result;
}

const client = await mongo.MongoClient.connect(MONGOS);
const names = process.argv.slice(2).length
  ? process.argv.slice(2)
  : Object.keys(KEYS);
for (const n of names) {
  if (!KEYS[n]) throw new Error(`unknown key ${n}`);
  await run(client, n);
}
await client.close();
