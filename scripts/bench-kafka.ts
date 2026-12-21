// Benchmarks for the Kafka path (README "Kafka and Flink", docs/kafka-flink-writeup.md).
// Not in bench/: those scripts are the published numbers and read CPU from Linux's /proc;
// this one runs anywhere and measures the MQTT drain again beside the Kafka one, on the
// same machine, with the same data (bench/lib.ts's telegrams, 1,000 devices).
//
// bun run build first. Needs MongoDB and Mosquitto (bun run infra:up) and Kafka
// (docker compose --profile kafka up -d kafka). Results: one JSON line per run on
// stdout and in docs/results/kafka.jsonl. --source amqp needs RabbitMQ
// (docker compose --profile rabbitmq up -d rabbitmq).
//
//   bun scripts/bench-kafka.ts drain --source kafka|mqtt|amqp [--total 200000] [--devices 1000]
//                                    [--consumers 1] [--publish 0|1]
//   bun scripts/bench-kafka.ts latency --rate 500 [--seconds 30] [--flush-ms 1000]
//
// drain: with the ingest stopped, queue `total` telegrams (one per device per minute of
//   simulated time) in Mosquitto (a persistent session), in RabbitMQ's queue (published
//   over its MQTT plugin, as gateways would) or in a fresh Kafka topic (6 partitions), then start `consumers` ingest processes (node dist/main.js) and time
//   first telegram received -> last batch written, across all of them. Checks that every
//   telegram arrived and every reading is in MongoDB. --publish 1 also publishes the
//   readings for Flink (the Kafka path's real setting).
// latency: the whole Kafka path live: MQTT publish -> bridge -> Kafka -> ingest ->
//   MongoDB -> readings topic. A telegram's latency is the readings record's timestamp
//   (set when the ingest publishes it, after the MongoDB write) minus the time it was
//   published over MQTT.
import { execFileSync, spawn, type ChildProcess } from 'node:child_process';
import { appendFileSync, mkdirSync } from 'node:fs';
import {
  Admin,
  Consumer,
  MessagesStreamModes,
  Producer,
  ProduceAcks,
  stringDeserializers,
  stringSerializer,
} from '@platformatic/kafka';
import mongoose from 'mongoose';
import { connect } from 'mqtt';
// @ts-expect-error bench/ imports with .ts extensions (Node type stripping); Bun runs it.
import { env, euridFor, PROFILES, telegramFor } from '../bench/lib.ts';

const mode = process.argv[2];
const arg = (name: string, def: string) => {
  const i = process.argv.indexOf(`--${name}`);
  return i > 0 ? process.argv[i + 1] : def;
};
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const BROKERS = [arg('brokers', '127.0.0.1:9095')];
// --mqtt-url: another broker, e.g. one with k8s/overlays/kafka's mosquitto.conf (1,000
// messages in flight per client instead of the compose broker's 20).
const MQTT_URL = arg('mqtt-url', env.MQTT_URL);
const MONGO = env.MONGODB_URI.replace(
  /\/[^/?]+(\?|$)/,
  '/sensorgrid_kafka_bench$1',
);
const run = `bench-${Date.now().toString(36)}`;
const devices = Number(arg('devices', '1000'));
// RabbitMQ (compose profile rabbitmq): gateways publish over its MQTT plugin, the app
// consumes the queue over AMQP; the management API purges and counts the queue.
const RABBIT_MQTT = arg(
  'rabbit-mqtt-url',
  'mqtt://gateway:gateway@127.0.0.1:1886',
);
const AMQP_URL = arg('amqp-url', 'amqp://sensorgrid:sensorgrid@127.0.0.1:5673');
// --queue: another queue bound to amq.topic (a classic one, to compare), consumed with
// --amqp-url's user.
const RABBIT_QUEUE = arg('queue', 'sensorgrid.telegrams');
const RABBIT_API = `http://127.0.0.1:15673/api/queues/%2F/${RABBIT_QUEUE}`;
const rabbitAuth = { authorization: `Basic ${btoa('admin:admin')}` };
async function queued(): Promise<number> {
  const res = await fetch(RABBIT_API, { headers: rabbitAuth });
  return ((await res.json()) as { messages?: number }).messages ?? 0;
}
async function purge() {
  await fetch(`${RABBIT_API}/contents`, {
    method: 'DELETE',
    headers: rabbitAuth,
  });
}
const admin = { 'x-admin-token': env.ADMIN_TOKEN };
type Stats = Record<string, number>;

// CPU seconds a process has used (user + system), from ps: works on macOS and Linux.
function cpuSecs(pid: number): number {
  const t = execFileSync('ps', ['-o', 'time=', '-p', String(pid)])
    .toString()
    .trim();
  const [rest, frac] = t.split('.');
  const parts = rest.split(/[-:]/).map(Number).reverse(); // s, m, h, d
  const secs = parts[0] + (parts[1] ?? 0) * 60 + (parts[2] ?? 0) * 3600;
  return secs + (parts[3] ?? 0) * 86400 + Number(`0.${frac ?? 0}`);
}

// CPU seconds a Docker container has used, from its cgroup (v2).
function containerCpuSecs(name: string): number {
  const stat = execFileSync('docker', [
    'exec',
    name,
    'cat',
    '/sys/fs/cgroup/cpu.stat',
  ]).toString();
  return Number(/usage_usec (\d+)/.exec(stat)?.[1] ?? 0) / 1e6;
}

// A clean database with one tenant and its devices, written directly.
async function setup() {
  const client = await new mongoose.mongo.MongoClient(MONGO).connect();
  const db = client.db();
  await db.dropDatabase();
  const tenantId = new mongoose.Types.ObjectId();
  await db.collection('tenants').insertOne({
    _id: tenantId,
    name: 'bench',
    apiKeyHash: 'x'.repeat(64),
  });
  await db.collection('devices').insertMany(
    Array.from({ length: devices }, (_, i) => ({
      tenantId,
      eurid: euridFor(i),
      eep: PROFILES[i % PROFILES.length],
      name: `bench ${i}`,
      location: `Floor ${(i % 3) + 1}`,
      deletedAt: null,
    })),
  );
  return client;
}

// Connecting with clean: true discards an MQTT session and what's queued for it.
async function wipeSession(clientId: string) {
  const c = connect(MQTT_URL, { clientId, clean: true });
  await new Promise((r) => c.once('connect', r));
  await c.endAsync();
}

async function createTopics(topics: string[]) {
  const a = new Admin({ clientId: run, bootstrapBrokers: BROKERS });
  await a.createTopics({ topics, partitions: 6, replicas: 1 });
  await a.close();
}

async function deleteTopics(topics: string[]) {
  const a = new Admin({ clientId: run, bootstrapBrokers: BROKERS });
  await a.deleteTopics({ topics }).catch(() => {});
  await a.close();
}

function startApp(port: number, extra: Record<string, string>) {
  return spawn('node', ['dist/main.js'], {
    env: {
      ...process.env,
      MONGODB_URI: MONGO,
      PORT: String(port),
      LOG_FORMAT: 'json',
      ...extra,
    },
    // BENCH_VERBOSE=1 shows the app's log (Nest logs to stdout, errors included).
    stdio: [
      'ignore',
      process.env.BENCH_VERBOSE ? 'inherit' : 'ignore',
      'inherit',
    ],
  });
}

async function stats(port: number): Promise<Stats | null> {
  try {
    const res = await fetch(`http://127.0.0.1:${port}/ingest/stats`, {
      headers: admin,
    });
    return (await res.json()) as Stats;
  } catch {
    return null;
  }
}

async function stop(p: ChildProcess) {
  p.kill('SIGTERM');
  await new Promise((r) => p.once('exit', r));
}

function record(result: Record<string, unknown>) {
  const line = JSON.stringify({ at: new Date().toISOString(), ...result });
  console.log(line);
  mkdirSync('docs/results', { recursive: true });
  appendFileSync('docs/results/kafka.jsonl', `${line}\n`);
}

// Telegram k of the backlog: device k % devices, one per device per simulated minute.
const t0 = Date.now() - 86_400_000;
function backlogTelegram(k: number) {
  const i = k % devices;
  const at = new Date(t0 + Math.floor(k / devices) * 60_000 + i * 50);
  return telegramFor(
    euridFor(i),
    PROFILES[i % PROFILES.length],
    at,
    ((k * 7919) % 1000) / 1000,
  );
}

// Publish the backlog over MQTT, QoS 1, from 4 gateway connections; returns messages/s.
async function publishBacklog(url: string, total: number): Promise<number> {
  const pubs = await Promise.all(
    [0, 1, 2, 3].map(
      (g) =>
        new Promise<ReturnType<typeof connect>>((r) => {
          const c = connect(url, { clientId: `${run}-gw-${g}` });
          c.once('connect', () => r(c));
        }),
    ),
  );
  const start = performance.now();
  let next = 0;
  await Promise.all(
    pubs.map(async (c, g) => {
      const inflight = new Set<Promise<unknown>>();
      for (;;) {
        const k = next++;
        if (k >= total) break;
        const p = c.publishAsync(
          `gateways/gw-${g}/telegrams`,
          JSON.stringify(backlogTelegram(k)),
          { qos: 1 },
        );
        inflight.add(p);
        void p.finally(() => inflight.delete(p));
        if (inflight.size >= 2000) await Promise.race(inflight);
      }
      await Promise.all(inflight);
    }),
  );
  const perSec = total / ((performance.now() - start) / 1000);
  await Promise.all(pubs.map((c) => c.endAsync()));
  return perSec;
}

async function drain() {
  const source = arg('source', 'kafka');
  const total = Number(arg('total', '200000'));
  const consumers = Number(arg('consumers', '1'));
  const publish = arg('publish', '0') === '1';
  if (!['kafka', 'mqtt', 'amqp'].includes(source))
    throw new Error(`unknown --source ${source}`);
  if (source === 'mqtt' && consumers !== 1)
    throw new Error('the MQTT drain has one persistent session: --consumers 1');
  const db = await setup();
  const telegrams = `${run}.telegrams`;
  const readings = `${run}.readings`;
  let fillPerSec: number;
  const appEnv: Record<string, string> = {};

  if (source === 'kafka') {
    await createTopics([telegrams, readings]);
    const p = new Producer<string, Buffer, string, string>({
      clientId: run,
      bootstrapBrokers: BROKERS,
      acks: ProduceAcks.LEADER,
      serializers: {
        key: stringSerializer,
        value: (d) => d,
        headerKey: stringSerializer,
        headerValue: stringSerializer,
      },
    });
    const start = performance.now();
    for (let k = 0; k < total; k += 2000) {
      const messages = [];
      for (let j = k; j < Math.min(total, k + 2000); j++) {
        const t = backlogTelegram(j);
        messages.push({
          topic: telegrams,
          key: t.senderId,
          value: Buffer.from(JSON.stringify(t)),
          headers: { gateway: `gw-${j % 4}` },
        });
      }
      await p.send({ messages });
    }
    fillPerSec = total / ((performance.now() - start) / 1000);
    await p.close();
    Object.assign(appEnv, {
      INGEST_SOURCE: 'kafka',
      KAFKA_BROKERS: BROKERS.join(','),
      KAFKA_TELEGRAMS_TOPIC: telegrams,
      KAFKA_READINGS_TOPIC: publish ? readings : '',
      KAFKA_INGEST_GROUP: `${run}-ingest`,
      KAFKA_CLIENT_ID: run,
    });
  } else if (source === 'amqp') {
    await purge();
    fillPerSec = await publishBacklog(RABBIT_MQTT, total);
    // Publisher confirms come once the quorum queue has the message, but check anyway.
    while ((await queued()) < total) await sleep(200);
    Object.assign(appEnv, {
      INGEST_SOURCE: 'amqp',
      AMQP_URL,
      AMQP_QUEUE: RABBIT_QUEUE,
    });
  } else {
    // A persistent session the broker queues for while the ingest is down (as bench/drain.ts).
    const clientId = `${run}-ingest`;
    const prime = connect(MQTT_URL, { clientId, clean: false });
    await new Promise((r) => prime.once('connect', r));
    await prime.subscribeAsync('gateways/+/telegrams', { qos: 1 });
    await prime.endAsync();
    fillPerSec = await publishBacklog(MQTT_URL, total);
    Object.assign(appEnv, { MQTT_URL: MQTT_URL, MQTT_CLIENT_ID: clientId });
  }

  const ports = Array.from({ length: consumers }, (_, i) => 3100 + i);
  const apps = ports.map((port) => startApp(port, appEnv));
  const cpu0 = new Map<number, number>();
  let all: Stats[] = [];
  const deadline = Date.now() + 15 * 60_000;
  for (;;) {
    all = (await Promise.all(ports.map(stats))).filter((s): s is Stats => !!s);
    apps.forEach((a, i) => {
      if (!cpu0.has(i) && all[i]?.received > 0) cpu0.set(i, cpuSecs(a.pid!));
    });
    const done = all.reduce(
      (n, s) =>
        n + s.stored + s.duplicate + s.teachIn + s.unknownDevice + s.invalid,
      0,
    );
    if (all.length === consumers && done >= total) break;
    if (Date.now() > deadline)
      throw new Error(`timeout: ${JSON.stringify(all)}`);
    await sleep(100);
  }
  const cpu = apps.map((a, i) => cpuSecs(a.pid!) - (cpu0.get(i) ?? 0));
  const first = Math.min(
    ...all.filter((s) => s.received).map((s) => s.firstReceivedAt),
  );
  const last = Math.max(...all.map((s) => s.lastFlushAt));
  const secs = (last - first) / 1000;
  const received = all.reduce((n, s) => n + s.received, 0);
  const inDb = await db.db().collection('readings').countDocuments();
  // MongoDB's readings per time-series bucket commit: how well a batch groups devices.
  const ts = (await db.db().command({ collStats: 'readings' })) as {
    timeseries?: { avgNumMeasurementsPerCommit?: number };
  };
  await Promise.all(apps.map(stop));
  if (source === 'kafka') await deleteTopics([telegrams, readings]);
  else if (source === 'amqp') await purge();
  // Remove the persistent session: left behind, the broker would queue every later
  // telegram for it (found the hard way: 3 GB in Mosquitto after a dozen runs).
  else if (source === 'mqtt') await wipeSession(`${run}-ingest`);
  await db.close();
  if (received !== total) throw new Error(`received ${received} of ${total}`);
  if (inDb !== total) throw new Error(`stored ${inDb} of ${total}`);
  record({
    test: 'drain',
    source,
    total,
    devices,
    consumers,
    publish,
    inFlight:
      source === 'kafka'
        ? (process.env.KAFKA_IN_FLIGHT ?? 'default')
        : undefined,
    prefetch:
      source === 'amqp' ? (process.env.AMQP_PREFETCH ?? 'default') : undefined,
    queue: source === 'amqp' ? RABBIT_QUEUE : undefined,
    fillPerSec: Math.round(fillPerSec),
    secs: +secs.toFixed(2),
    perSec: Math.round(total / secs),
    perConsumer: all.map((s) => s.received),
    perCommit: ts.timeseries?.avgNumMeasurementsPerCommit,
    flushes: all.reduce((n, s) => n + s.flushes, 0),
    appCores: cpu.map((c) => +(c / secs).toFixed(2)),
  });
}

async function latency() {
  const rate = Number(arg('rate', '500'));
  const seconds = Number(arg('seconds', '30'));
  const flushMs = arg('flush-ms', '1000');
  const db = await setup();
  const telegrams = `${run}.telegrams`;
  const readings = `${run}.readings`;
  await createTopics([telegrams, readings]);
  const kafka = {
    KAFKA_BROKERS: BROKERS.join(','),
    KAFKA_TELEGRAMS_TOPIC: telegrams,
    KAFKA_READINGS_TOPIC: readings,
    KAFKA_CLIENT_ID: run,
  };
  const app = startApp(3100, {
    ...kafka,
    INGEST_SOURCE: 'kafka',
    INGEST_FLUSH_MS: flushMs,
    KAFKA_INGEST_GROUP: `${run}-ingest`,
  });
  // --ingress <binary>: mqtt-kafka-ingress (a separate repo) replaces Mosquitto and the
  // bridge: gateways publish to it, and it acks each telegram once Kafka has it.
  const ingress = arg('ingress', '');
  const bridge = ingress
    ? spawn(ingress, [], {
        env: {
          ...process.env,
          KAFKA_BROKERS: BROKERS.join(','),
          ROUTES: `gateways/+/telegrams=${telegrams}`,
          KEY_FROM: 'json:senderId',
          KEY_UPPERCASE: 'true',
          KEY_HEX_LEN: '8',
          HEADERS: 'gateway=topic:1',
          LISTEN: '127.0.0.1:1895',
          HTTP_LISTEN: '127.0.0.1:3199',
        },
        stdio: ['ignore', 'ignore', 'inherit'],
      })
    : spawn('node', ['dist/bridge.js'], {
        env: {
          ...process.env,
          ...kafka,
          PORT: '3199',
          MQTT_URL: MQTT_URL,
          MQTT_CLIENT_ID: `${run}-bridge`,
          MQTT_SHARE_GROUP: run,
          LOG_FORMAT: 'json',
        },
        stdio: ['ignore', 'ignore', 'inherit'],
      });
  const gatewayUrl = ingress ? 'mqtt://127.0.0.1:1895' : MQTT_URL;
  // Both up: the ingest answers, the bridge (or ingress) is ready.
  for (;;) {
    const ok = await Promise.all([
      stats(3100),
      fetch('http://127.0.0.1:3199/ready').then(
        (r) => r.ok,
        () => false,
      ),
    ]);
    if (ok[0] && ok[1]) break;
    await sleep(200);
  }
  await sleep(3000); // the ingest joins its consumer group

  const consumer = new Consumer({
    clientId: `${run}-latency`,
    groupId: `${run}-latency`,
    bootstrapBrokers: BROKERS,
    deserializers: stringDeserializers,
  });
  const stream = await consumer.consume({
    topics: [readings, telegrams],
    mode: MessagesStreamModes.EARLIEST,
    maxWaitTime: 100,
  });
  const sentAt = new Map<string, number>(); // device|ts -> publish time
  const lat: number[] = [];
  // publish -> read back from the telegrams topic: the front door alone (broker and
  // bridge, or the ingress), plus one fetch.
  const front: number[] = [];
  const reading = (async () => {
    for await (const msg of stream) {
      if (msg.topic === telegrams) {
        const t = JSON.parse(msg.value) as {
          senderId: string;
          receivedAt: string;
        };
        const at = sentAt.get(`${t.senderId}|${Date.parse(t.receivedAt)}`);
        // Read on this host's clock: Kafka's own timestamps come from the Docker VM's,
        // which was found about 140 ms apart.
        if (at !== undefined) front.push(Date.now() - at);
        continue;
      }
      const r = JSON.parse(msg.value) as { deviceId: string; ts: number };
      const t = sentAt.get(`${r.deviceId}|${r.ts}`);
      if (t !== undefined) lat.push(Number(msg.timestamp) - t);
    }
  })();

  const gw = connect(gatewayUrl, { clientId: `${run}-gw` });
  await new Promise((r) => gw.once('connect', r));
  const total = rate * seconds;
  const container = arg('mqtt-container', '');
  const cpu0 = cpuSecs(bridge.pid!);
  const broker0 = container ? containerCpuSecs(container) : 0;
  const start = performance.now();
  let k = 0;
  // Every 10 ms, publish what's due: an even rate, not bursts once a second.
  while (k < total) {
    const due = Math.min(
      total,
      Math.floor(((performance.now() - start) / 1000) * rate),
    );
    for (; k < due; k++) {
      const i = k % devices;
      const now = Date.now();
      const t = telegramFor(
        euridFor(i),
        PROFILES[i % PROFILES.length],
        new Date(now),
        Math.random(),
      );
      sentAt.set(`${t.senderId}|${now}`, now);
      gw.publish(`gateways/gw-1/telegrams`, JSON.stringify(t), { qos: 1 });
    }
    await sleep(10);
  }
  const sendSecs = (performance.now() - start) / 1000;
  const frontCpu = cpuSecs(bridge.pid!) - cpu0;
  const brokerCpu = container
    ? containerCpuSecs(container) - broker0
    : undefined;
  const deadline = Date.now() + 60_000;
  while (lat.length < total && Date.now() < deadline) await sleep(200);
  await gw.endAsync();
  await stream.close();
  await reading.catch(() => {});
  await consumer.close(true);
  const s = await stats(3100);
  await Promise.all([stop(app), stop(bridge)]);
  await deleteTopics([telegrams, readings]);
  await db.close();
  if (!ingress) await wipeSession(`${run}-bridge`);

  const pcts = (xs: number[]) => {
    const sorted = [...xs].sort((a, b) => a - b);
    const pct = (p: number) =>
      sorted[
        Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))
      ];
    return { p50: pct(50), p90: pct(90), p99: pct(99), max: sorted.at(-1) };
  };
  record({
    test: 'latency',
    rate,
    seconds,
    flushMs: Number(flushMs),
    mqtt: ingress
      ? 'mqtt-kafka-ingress'
      : MQTT_URL === env.MQTT_URL
        ? 'compose (20 in flight)'
        : MQTT_URL,
    ingressKafkaConfig: ingress ? process.env.KAFKA_CONFIG : undefined,
    sent: total,
    sendPerSec: Math.round(total / sendSecs),
    seen: lat.length,
    stored: s?.stored,
    ms: pcts(lat),
    frontSeen: front.length,
    frontMs: pcts(front),
    // CPU while sending: the bridge or ingress process, plus the broker's container
    // (--mqtt-container) on the bridge path.
    frontCores: +(frontCpu / sendSecs).toFixed(2),
    brokerCores:
      brokerCpu === undefined ? undefined : +(brokerCpu / sendSecs).toFixed(2),
  });
}

if (mode === 'drain') await drain();
else if (mode === 'latency') await latency();
else
  throw new Error('usage: bun scripts/bench-kafka.ts drain|latency [options]');
