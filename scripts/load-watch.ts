// README exercise 9: watches one load test. Every 5 s it prints one JSON line with
// - the ingest's /ingest/stats as rates (telegrams received and readings stored per second);
// - CPU in cores of the ingest and the simulator (from ps), and of MongoDB and Mosquitto
//   (their cgroup cpu.stat), plus the ingest's resident memory;
// - the ingest's event-loop delay (scripts/loop-delay.mjs, loaded with node --import);
// - Mosquitto's own counters from $SYS: messages received and sent per second over the
//   last minute, messages stored (queued for clients) and messages dropped.
// Usage: bun scripts/load-watch.ts <ingest pid> <simulator pid> [seconds=60]
import { execFileSync } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import { connect } from 'mqtt';

const env = Object.fromEntries(
  readFileSync('.env', 'utf8')
    .split('\n')
    .filter((l) => l.includes('=') && !l.startsWith('#'))
    .map((l) => [l.slice(0, l.indexOf('=')), l.slice(l.indexOf('=') + 1)]),
);
const [appPid, simPid] = process.argv.slice(2, 4);
const seconds = Number(process.argv[4] ?? 60);
const api = `http://127.0.0.1:${process.env.PORT ?? env.PORT ?? 3000}`;
const loopFile =
  process.env.LOOP_DELAY_FILE ?? '/tmp/sensorgrid-loop-delay.jsonl';

// CPU seconds so far (ps TIME, [[dd-]hh:]mm:ss.cc) and RSS in MB of a process.
function proc(pid: string): { cpu: number; rssMb: number } | undefined {
  try {
    const [time, rss] = execFileSync('ps', ['-o', 'time=,rss=', '-p', pid])
      .toString()
      .trim()
      .split(/\s+/);
    const parts = time.replace('-', ':').split(':').map(Number);
    const cpu = parts.reduce((acc, p) => acc * 60 + p, 0);
    return { cpu, rssMb: Math.round(Number(rss) / 1024) };
  } catch {
    return undefined;
  }
}

// CPU seconds so far of a container, from its cgroup (docker stats only samples a moment).
const containerCpu = (name: string) =>
  Number(
    /usage_usec (\d+)/.exec(
      execFileSync('docker', [
        'exec',
        name,
        'cat',
        '/sys/fs/cgroup/cpu.stat',
      ]).toString(),
    )![1],
  ) / 1e6;
const MONGO = process.env.LOAD_MONGO_CONTAINER ?? 'sensorgrid-mongo-1';
const BROKER = process.env.LOAD_MQTT_CONTAINER ?? 'sensorgrid-mqtt-1';
const containers = () => ({
  mongo: containerCpu(MONGO),
  mosquitto: containerCpu(BROKER),
});

const sys: Record<string, number> = {};
const mqtt = connect(process.env.MQTT_URL ?? env.MQTT_URL);
mqtt.on('connect', () => mqtt.subscribe('$SYS/broker/#'));
mqtt.on('message', (topic, payload) => {
  const n = Number(payload.toString());
  if (!Number.isNaN(n)) sys[topic.replace('$SYS/broker/', '')] = n;
});

type Stats = Record<
  | 'received'
  | 'stored'
  | 'flushes'
  | 'teachIn'
  | 'unknownDevice'
  | 'invalid'
  | 'duplicate',
  number
>;
const stats = async () =>
  (await (
    await fetch(`${api}/ingest/stats`, {
      headers: { 'x-admin-token': env.ADMIN_TOKEN },
    })
  ).json()) as Stats;

let prev = {
  at: Date.now(),
  s: await stats(),
  app: proc(appPid),
  sim: proc(simPid),
  c: containers(),
};
const end = Date.now() + seconds * 1000;
while (Date.now() < end) {
  await new Promise((r) => setTimeout(r, 5000));
  const [s, app, sim, c] = [
    await stats(),
    proc(appPid),
    proc(simPid),
    containers(),
  ];
  const at = Date.now();
  const dt = (at - prev.at) / 1000;
  const lines = existsSync(loopFile)
    ? readFileSync(loopFile, 'utf8').trim().split('\n')
    : [];
  const loop = lines.length
    ? (JSON.parse(lines.at(-1)!) as { p50: number; p99: number; max: number })
    : undefined;
  console.log(
    JSON.stringify({
      t: Math.round((at - end) / 1000 + seconds),
      receivedPerS: Math.round((s.received - prev.s.received) / dt),
      storedPerS: Math.round((s.stored - prev.s.stored) / dt),
      flushesPerS: +((s.flushes - prev.s.flushes) / dt).toFixed(1),
      // Received but not yet stored (and not dropped on purpose): in the batch buffer.
      backlog:
        s.received -
        s.stored -
        s.teachIn -
        s.unknownDevice -
        s.invalid -
        s.duplicate,
      ingestCores:
        app && prev.app ? +((app.cpu - prev.app.cpu) / dt).toFixed(2) : null,
      ingestRssMb: app?.rssMb,
      simCores:
        sim && prev.sim ? +((sim.cpu - prev.sim.cpu) / dt).toFixed(2) : null,
      mongoCores: +((c.mongo - prev.c.mongo) / dt).toFixed(2),
      mosquittoCores: +((c.mosquitto - prev.c.mosquitto) / dt).toFixed(2),
      loopMs: loop,
      broker: {
        // $SYS 1-minute averages are per minute; these are per second, PUBACKs included.
        inPerS: Math.round((sys['load/messages/received/1min'] ?? 0) / 60),
        outPerS: Math.round((sys['load/messages/sent/1min'] ?? 0) / 60),
        stored: sys['store/messages/count'],
        dropped: sys['publish/messages/dropped'],
      },
    }),
  );
  prev = { at, s, app, sim, c };
}
mqtt.end();
