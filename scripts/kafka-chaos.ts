// Broker kill test for the three-node Kafka on k3s (k8s/overlays/kafka, README "Kafka
// and Flink"). Each round creates a fresh topic like the real ones (6 partitions, 3
// replicas, min.insync.replicas=2 from the brokers), runs Kafka's own verifiable
// producer against it (acks=all, idempotent, one numbered message at a time at a fixed
// rate), force-deletes brokers in the middle, then reads the topic back. Every message
// the producer saw acknowledged must be there, exactly once.
//
// Rounds alternate one broker down (rotating kafka-0, -1, -2: writes should carry on)
// with two down (below min.insync.replicas and the controller quorum: writes should stop
// until one is back, and still nothing acknowledged may go missing).
//
// The producer runs in a throwaway pod labelled app=kafka-topics, which the network
// policy already lets reach the brokers, as the admin client (the INTERNAL listener with
// the kafka-admin certificate): this tests replication, not the client listener.
// Results: one JSON line per round on stdout and in docs/results/kafka-chaos.jsonl.
//
//   bun scripts/kafka-chaos.ts [--rounds 6] [--rate 500] [--seconds 40] [--context kiri]
import { execFileSync, spawn } from 'node:child_process';
import { appendFileSync, mkdirSync } from 'node:fs';

const arg = (name: string, def: string) => {
  const i = process.argv.indexOf(`--${name}`);
  return i > 0 ? process.argv[i + 1] : def;
};
const CONTEXT = arg('context', 'kiri');
const NS = 'sensorgrid-kafka';
const ROUNDS = Number(arg('rounds', '6'));
const RATE = Number(arg('rate', '500'));
const SECONDS = Number(arg('seconds', '40'));
const POD = 'kafka-chaos';
const BIN = '/opt/kafka/bin';
// The admin listener, with the kafka-admin client certificate (kafka-admin.properties).
const BOOTSTRAP = 'kafka:9094';
const AUTH = '--command-config /etc/kafka/admin-config/kafka-admin.properties';
const IMAGE =
  'apache/kafka:4.2.2@sha256:1213eb3943d551e5ed1fca7a4e109001cee35770b66a02a0c37a8964efe09b69';
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function kubectl(args: string[]): string {
  return execFileSync('kubectl', ['--context', CONTEXT, '-n', NS, ...args], {
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'pipe'],
    maxBuffer: 256 * 1024 * 1024,
  });
}
const inPod = (cmd: string) =>
  kubectl([
    'exec',
    POD,
    '--',
    '/bin/sh',
    '-c',
    `KAFKA_HEAP_OPTS=-Xmx256m ${cmd}`,
  ]);

function record(line: Record<string, unknown>) {
  const json = JSON.stringify({ at: new Date().toISOString(), ...line });
  console.log(json);
  mkdirSync('docs/results', { recursive: true });
  appendFileSync('docs/results/kafka-chaos.jsonl', `${json}\n`);
}

// Kustomize adds a content hash to ConfigMap names: take the ones the brokers mount.
function configMapName(base: string): string {
  const volumes = JSON.parse(
    kubectl([
      'get',
      'sts',
      'kafka',
      '-o',
      'jsonpath={.spec.template.spec.volumes}',
    ]),
  ) as { configMap?: { name: string } }[];
  const name = volumes
    .map((v) => v.configMap?.name)
    .find(
      (n) => n !== undefined && new RegExp(`^${base}-[a-z0-9]{10}$`).test(n),
    );
  if (!name)
    throw new Error(`the kafka StatefulSet mounts no ${base} ConfigMap`);
  return name;
}

function startPod() {
  const overrides = {
    apiVersion: 'v1',
    metadata: { labels: { app: 'kafka-topics' } },
    spec: {
      automountServiceAccountToken: false,
      securityContext: {
        runAsNonRoot: true,
        runAsUser: 1000,
        runAsGroup: 1000,
        seccompProfile: { type: 'RuntimeDefault' },
      },
      volumes: [
        {
          name: 'admin-config',
          configMap: { name: configMapName('kafka-config') },
        },
        { name: 'admin-tls', secret: { secretName: 'kafka-admin-tls' } },
        { name: 'ca', configMap: { name: configMapName('kafka-ca') } },
      ],
      containers: [
        {
          name: POD,
          image: IMAGE,
          command: ['sleep', 'infinity'],
          resources: {
            requests: { cpu: '100m', memory: '384Mi' },
            limits: { memory: '768Mi' },
          },
          securityContext: {
            allowPrivilegeEscalation: false,
            capabilities: { drop: ['ALL'] },
          },
          volumeMounts: [
            { name: 'admin-config', mountPath: '/etc/kafka/admin-config' },
            { name: 'admin-tls', mountPath: '/etc/kafka/admin' },
            { name: 'ca', mountPath: '/etc/kafka/ca' },
          ],
        },
      ],
    },
  };
  kubectl(['delete', 'pod', POD, '--ignore-not-found', '--wait=true']);
  kubectl([
    'run',
    POD,
    `--image=${IMAGE}`,
    '--restart=Never',
    `--overrides=${JSON.stringify(overrides)}`,
  ]);
  kubectl(['wait', '--for=condition=Ready', `pod/${POD}`, '--timeout=120s']);
}

// All three brokers ready, and no partition (of any topic) missing a replica.
async function healthy(timeoutMs = 180_000) {
  const until = Date.now() + timeoutMs;
  while (Date.now() < until) {
    try {
      const ready = kubectl([
        'get',
        'pods',
        '-l',
        'app=kafka',
        '-o',
        'jsonpath={.items[*].status.containerStatuses[0].ready}',
      ]);
      if (ready.split(' ').filter((r) => r === 'true').length === 3) {
        const under = inPod(
          `${BIN}/kafka-topics.sh --bootstrap-server ${BOOTSTRAP} ${AUTH} --describe --under-replicated-partitions`,
        );
        if (under.trim() === '') return Date.now();
      }
    } catch {
      // a broker or the quorum is still coming back
    }
    await sleep(2000);
  }
  throw new Error('Kafka did not become healthy');
}

function kill(pods: string[]) {
  kubectl([
    'delete',
    'pod',
    ...pods,
    '--grace-period=0',
    '--force',
    '--wait=false',
  ]);
}

interface Event {
  name: string;
  value?: string;
  partition?: number;
  offset?: number;
  exception?: string;
}

async function round(n: number) {
  const two = n % 2 === 1;
  const first = Math.floor(n / 2) % 3;
  const victims = two
    ? [`kafka-${first}`, `kafka-${(first + 1) % 3}`]
    : [`kafka-${first}`];
  const topic = `sensorgrid.chaos-${Date.now()}`;
  inPod(
    `${BIN}/kafka-topics.sh --bootstrap-server ${BOOTSTRAP} ${AUTH} --create --topic ${topic} --partitions 6 --replication-factor 3`,
  );
  const total = RATE * SECONDS;
  const producer = spawn(
    'kubectl',
    [
      '--context',
      CONTEXT,
      '-n',
      NS,
      'exec',
      POD,
      '--',
      '/bin/sh',
      '-c',
      `KAFKA_HEAP_OPTS=-Xmx256m ${BIN}/kafka-verifiable-producer.sh --bootstrap-server ${BOOTSTRAP} --topic ${topic} --max-messages ${total} --throughput ${RATE} --acks -1 --command-config /dev/stdin <<EOF
$(cat /etc/kafka/admin-config/kafka-admin.properties)
enable.idempotence=true
retries=2147483647
delivery.timeout.ms=180000
EOF`,
    ],
    { stdio: ['ignore', 'pipe', 'ignore'] },
  );
  let buf = '';
  const acked: string[] = [];
  let lastAck = 0;
  let maxAckGapMs = 0;
  const errors: Record<string, number> = {};
  producer.stdout.on('data', (d: Buffer) => {
    buf += d.toString();
    const lines = buf.split('\n');
    buf = lines.pop() ?? '';
    for (const l of lines) {
      if (!l.startsWith('{')) continue;
      const e = JSON.parse(l) as Event;
      if (e.name === 'producer_send_success') {
        acked.push(e.value ?? '');
        const now = Date.now();
        if (lastAck) maxAckGapMs = Math.max(maxAckGapMs, now - lastAck);
        lastAck = now;
      }
      if (e.name === 'producer_send_error') {
        const k = (e.exception ?? 'unknown').split(':')[0] ?? 'unknown';
        errors[k] = (errors[k] ?? 0) + 1;
      }
    }
  });
  const exited = new Promise<number | null>((r) => producer.on('exit', r));

  await sleep((SECONDS * 1000) / 4);
  const killedAt = Date.now();
  const ackedAtKill = acked.length;
  kill(victims);
  // The StatefulSet recreates the deleted pods straight away; with two down, writes wait
  // (the producer retries for up to 3 minutes) until one is back in sync.
  const code = await exited;
  const back = await healthy();
  const consumed = inPod(
    `${BIN}/kafka-console-consumer.sh --bootstrap-server ${BOOTSTRAP} ${AUTH} --topic ${topic} --from-beginning --timeout-ms 20000 2>/dev/null`,
  )
    .split('\n')
    // The values are the producer's numbers; anything else is a tool's notice.
    .filter((v) => /^\d+$/.test(v));
  const seen = new Map<string, number>();
  for (const v of consumed) seen.set(v, (seen.get(v) ?? 0) + 1);
  const lost = acked.filter((v) => !seen.has(v));
  const duplicates = [...seen.values()].filter((c) => c > 1).length;
  inPod(
    `${BIN}/kafka-topics.sh --bootstrap-server ${BOOTSTRAP} ${AUTH} --delete --topic ${topic}`,
  );
  const ok =
    code === 0 &&
    acked.length > 0 &&
    lost.length === 0 &&
    duplicates === 0 &&
    (two || acked.length === total);
  record({
    round: n + 1,
    killed: victims,
    sent: total,
    acked: acked.length,
    ackedBeforeKill: ackedAtKill,
    errors,
    maxAckGapMs, // the longest wait between two acknowledgements: how long writes stalled
    consumed: consumed.length,
    lost: lost.length,
    duplicates,
    healthyAfterKillSec: Math.round((back - killedAt) / 1000),
    ok,
  });
  return ok;
}

startPod();
await healthy();
let passed = 0;
try {
  for (let n = 0; n < ROUNDS; n++) if (await round(n)) passed++;
} finally {
  kubectl(['delete', 'pod', POD, '--ignore-not-found', '--wait=false']);
}
console.log(`${passed}/${ROUNDS} rounds passed`);
process.exit(passed === ROUNDS ? 0 : 1);
