// How fast can MongoDB take readings, without NestJS or MQTT in the way?
// Spawns N writer processes, each with its own connection, inserting pre-built
// readings with insertMany. Reports readings/s and CPU of Mongo and the writers.
//
// node bench/mongo-write.ts --kind ts|plain --writers 4 --batch 1000 --total 400000
import { fork } from 'node:child_process';
import mongoose from 'mongoose';
import { arg, containerCpu, env, readingFor } from './lib.ts';

const kind = arg('kind', 'ts');
const writers = Number(arg('writers', '1'));
const batch = Number(arg('batch', '1000'));
const total = Number(arg('total', '400000'));
const coll = `bench_${kind}`;
const sorted = process.argv.includes('--sorted');
const devices = Number(arg('devices', '1000')); // distinct devices the readings spread over
const noIndex = process.argv.includes('--noindex'); // sort each batch by device before insert
const uri = env.MONGODB_URI;

if (process.argv.includes('--child')) {
  // Writer: build its share in memory first, then insert when told to.
  const part = Number(arg('part', '0'));
  const client = await new mongoose.mongo.MongoClient(uri).connect();
  const c = client.db().collection(coll);
  const n = total / writers;
  const tenant = new mongoose.Types.ObjectId('6b0000000000000000000001');
  const t0 = Date.now() - 6 * 3600_000;
  const docs = Array.from({ length: n }, (_, k) => {
    const i = part * n + k;
    return readingFor(tenant, i % devices, new Date(t0 + Math.floor(i / devices) * 1000 + (i % devices)), Math.random());
  });
  // --presort: order the whole share by device, then time, as a compaction job would.
  if (process.argv.includes('--presort')) {
    docs.sort((a, b) => (a.meta.deviceId < b.meta.deviceId ? -1 : a.meta.deviceId > b.meta.deviceId ? 1 : +a.ts - +b.ts));
  }
  process.send!('ready');
  process.once('message', async () => {
    const cpu0 = process.cpuUsage();
    for (let i = 0; i < docs.length; i += batch) {
      const chunk = docs.slice(i, i + batch);
      if (sorted) chunk.sort((a, b) => (a.meta.deviceId < b.meta.deviceId ? -1 : a.meta.deviceId > b.meta.deviceId ? 1 : +a.ts - +b.ts));
      await c.insertMany(chunk, { ordered: false });
    }
    const cpu = process.cpuUsage(cpu0);
    process.send!({ cpu: (cpu.user + cpu.system) / 1e6 });
    await client.close();
    process.exit(0);
  });
} else {
  const client = await new mongoose.mongo.MongoClient(uri).connect();
  const db = client.db();
  await db.collection(coll).drop().catch(() => {});
  if (kind === 'ts') {
    await db.createCollection(coll, { timeseries: { timeField: 'ts', metaField: 'meta', granularity: 'seconds' } });
  } else {
    await db.createCollection(coll);
  }
  if (!noIndex) await db.collection(coll).createIndex({ 'meta.tenantId': 1, 'meta.deviceId': 1, ts: -1 });

  const kids = Array.from({ length: writers }, (_, part) =>
    fork(import.meta.filename, [...process.argv.slice(2), '--child', '--part', String(part)]),
  );
  await Promise.all(kids.map((k) => new Promise((r) => k.once('message', r))));
  const mongo0 = containerCpu('sensorgrid-mongo-1');
  const t0 = performance.now();
  const done = kids.map((k) => new Promise<{ cpu: number }>((r) => k.once('message', r as never)));
  kids.forEach((k) => k.send('go'));
  const results = await Promise.all(done);
  const secs = (performance.now() - t0) / 1000;
  const mongoCores = (containerCpu('sensorgrid-mongo-1') - mongo0) / secs;
  const writerCores = results.reduce((s, r) => s + r.cpu, 0) / secs;
  const count = await db.collection(coll).countDocuments();
  let buckets: unknown;
  if (kind === 'ts') {
    const st = (await db.command({ collStats: coll })).timeseries ?? {};
    buckets = Object.fromEntries(
      Object.entries(st).filter(([k]) => /^(bucketCount|numBucketInserts|numBucketUpdates|numBucketsOpenedDueToMetadata|numBucketsClosedDueToCount|numBucketsClosedDueToSize|numBucketsClosedDueToTimeForward|numBucketsClosedDueToMemoryThreshold|numBucketsReopened|numBucketsArchivedDueToMemoryThreshold|numCommits|numMeasurementsCommitted|avgNumMeasurementsPerCommit)$/.test(k)),
    );
  }
  console.log(
    JSON.stringify({ kind, sorted, presort: process.argv.includes('--presort'), devices, noIndex, writers, batch, total, count, secs: +secs.toFixed(2), perSec: Math.round(total / secs), mongoCores: +mongoCores.toFixed(2), writerCores: +writerCores.toFixed(2), buckets }),
  );
  await client.close();
}
