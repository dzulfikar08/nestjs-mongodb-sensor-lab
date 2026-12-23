// Kill test for the Flink job on k3s (k8s/overlays/kafka, README "Kafka and Flink").
// Each round asks Flink for a checkpoint, then force-deletes pods a few milliseconds
// later, so the kill lands while that checkpoint is being written. A round passes when the
// job is running again, resumed from a checkpoint at least as new as the last one that
// had completed (never from scratch), and a new checkpoint has completed since. Targets
// rotate through the JobManager, the TaskManager, both, Garage (the S3 store holding the
// checkpoints and HA files), and the JobManager with Garage.
//
// What it can't do is cut the node's power: the failure of 22 December 2026 (an empty HA
// file on a local volume after the VM went down mid-checkpoint). Garage syncs before it
// answers a PUT, and a PUT is all or nothing; a pod kill exercises the rest.
//
// Results: one JSON line per round on stdout and in docs/results/flink-chaos.jsonl.
//
//   bun scripts/flink-chaos.ts [--rounds 10] [--context kiri]
//   bun scripts/flink-chaos.ts alert [--context kiri]
//
// alert: scales the JobManager to zero and times how long Prometheus takes to fire
//   FlinkJobNotRunning (alerts.yml), then scales it back and waits for the job.
import { execFileSync } from 'node:child_process';
import { appendFileSync, mkdirSync } from 'node:fs';

const arg = (name: string, def: string) => {
  const i = process.argv.indexOf(`--${name}`);
  return i > 0 ? process.argv[i + 1] : def;
};
const mode = process.argv[2] === 'alert' ? 'alert' : 'kill';
const CONTEXT = arg('context', 'kiri');
const NS = 'sensorgrid-kafka';
const ROUNDS = Number(arg('rounds', '10'));
const FLINK = `/api/v1/namespaces/${NS}/services/flink-jobmanager:8081/proxy`;
const PROM = `/api/v1/namespaces/${NS}/services/prometheus:9090/proxy`;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function kubectl(args: string[], input?: string): string {
  return execFileSync('kubectl', ['--context', CONTEXT, '-n', NS, ...args], {
    encoding: 'utf8',
    input,
    stdio: ['pipe', 'pipe', 'pipe'],
  });
}
// The API server's service proxy: no port-forward needed. Undefined while the service
// has no ready pod (the JobManager is restarting).
function get<T>(path: string): T | undefined {
  try {
    return JSON.parse(kubectl(['get', '--raw', path])) as T;
  } catch {
    return undefined;
  }
}

interface Checkpoints {
  latest: {
    completed: { id: number; latest_ack_timestamp: number } | null;
    restored: {
      id: number;
      restore_timestamp: number;
      is_savepoint: boolean;
    } | null;
  };
}
const jobId = () =>
  get<{ jobs: { jid: string; name: string; state: string }[] }>(
    `${FLINK}/jobs/overview`,
  )?.jobs.find((j) => j.name === 'sensorgrid' && j.state === 'RUNNING')?.jid;

const TARGETS: { name: string; selectors: string[] }[] = [
  { name: 'jobmanager', selectors: ['app=flink,component=jobmanager'] },
  { name: 'taskmanager', selectors: ['app=flink,component=taskmanager'] },
  { name: 'jobmanager+taskmanager', selectors: ['app=flink'] },
  { name: 'garage', selectors: ['app=garage'] },
  {
    name: 'jobmanager+garage',
    selectors: ['app=flink,component=jobmanager', 'app=garage'],
  },
];

function record(line: Record<string, unknown>) {
  const json = JSON.stringify({ at: new Date().toISOString(), ...line });
  console.log(json);
  mkdirSync('docs/results', { recursive: true });
  appendFileSync('docs/results/flink-chaos.jsonl', `${json}\n`);
}

async function killRound(round: number) {
  const target = TARGETS[round % TARGETS.length];
  const jid = jobId();
  if (!jid)
    throw new Error(
      'the sensorgrid job is not running; start it before the test',
    );
  const before = get<Checkpoints>(`${FLINK}/jobs/${jid}/checkpoints`)?.latest
    .completed;
  if (!before)
    throw new Error('no completed checkpoint yet; wait 30 s and try again');

  // Anywhere in the 30 s checkpoint cycle, then a checkpoint of our own, then the kill.
  await sleep(Math.random() * 30_000);
  kubectl(
    ['create', '--raw', `${FLINK}/jobs/${jid}/checkpoints`, '-f', '-'],
    '{}',
  );
  await sleep(Math.random() * 150);
  const killedAt = Date.now();
  for (const selector of target.selectors) {
    kubectl([
      'delete',
      'pod',
      '-l',
      selector,
      '--grace-period=0',
      '--force',
      '--wait=false',
    ]);
  }

  // Recovered: running, and a checkpoint completed after the kill. If the JobManager came
  // back, it must have restored from a checkpoint no older than `before`.
  const deadline = killedAt + 300_000;
  while (Date.now() < deadline) {
    await sleep(2_000);
    const id = jobId();
    const cp = id
      ? get<Checkpoints>(`${FLINK}/jobs/${id}/checkpoints`)
      : undefined;
    const done = cp?.latest.completed;
    if (!id || !done || done.latest_ack_timestamp <= killedAt) continue;
    const restored = cp.latest.restored;
    const restartedJob = restored
      ? restored.restore_timestamp > killedAt
      : false;
    // A job started from scratch would number its checkpoints from 1 again, so
    // done.id > before.id also rules that out. A kill of Garage alone may not restart
    // the job at all (failed checkpoints are tolerated); then there's no new restore.
    const ok =
      id === jid &&
      (!restartedJob || (restored?.id ?? -1) >= before.id) &&
      done.id > before.id;
    record({
      round,
      target: target.name,
      ok,
      lastCompletedBefore: before.id,
      restoredFrom: restartedJob ? restored?.id : null,
      firstCheckpointAfter: done.id,
      recoveredSeconds:
        Math.round((done.latest_ack_timestamp - killedAt) / 100) / 10,
    });
    return ok;
  }
  record({
    round,
    target: target.name,
    ok: false,
    lastCompletedBefore: before.id,
    error: 'no recovery in 5 minutes',
  });
  return false;
}

async function alertTest() {
  type Alerts = {
    data: { alerts: { labels: { alertname: string }; state: string }[] };
  };
  const firing = () =>
    get<Alerts>(`${PROM}/api/v1/alerts`)?.data.alerts.some(
      (a) =>
        a.labels.alertname === 'FlinkJobNotRunning' && a.state === 'firing',
    ) ?? false;
  if (firing()) throw new Error('FlinkJobNotRunning is already firing');
  kubectl(['scale', 'deploy/flink-jobmanager', '--replicas=0']);
  const stoppedAt = Date.now();
  let firedSeconds: number | null = null;
  try {
    while (Date.now() - stoppedAt < 600_000) {
      await sleep(5_000);
      if (firing()) {
        firedSeconds = Math.round((Date.now() - stoppedAt) / 1000);
        break;
      }
    }
  } finally {
    kubectl(['scale', 'deploy/flink-jobmanager', '--replicas=1']);
  }
  const back = Date.now();
  while (!jobId() && Date.now() - back < 300_000) await sleep(2_000);
  record({
    test: 'alert',
    alert: 'FlinkJobNotRunning',
    firedSeconds,
    jobBackSeconds: Math.round((Date.now() - back) / 1000),
  });
  return firedSeconds !== null;
}

if (mode === 'alert') {
  process.exit((await alertTest()) ? 0 : 1);
}
let passed = 0;
for (let round = 0; round < ROUNDS; round++) {
  if (await killRound(round)) passed++;
  else break; // leave the failure in place to look at
}
console.error(`${passed} of ${ROUNDS} rounds passed`);
process.exit(passed === ROUNDS ? 0 : 1);
