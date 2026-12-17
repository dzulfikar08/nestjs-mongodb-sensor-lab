// Shared helpers for the benchmarks: env, CPU accounting, data generation.
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';

export const env: Record<string, string> = Object.fromEntries(
  readFileSync(new URL('../.env', import.meta.url), 'utf8')
    .split('\n')
    .filter((l) => l.includes('=') && !l.startsWith('#'))
    .map((l) => [l.slice(0, l.indexOf('=')), l.slice(l.indexOf('=') + 1)]),
);

// Benchmarks use their own database so they never touch the dev data.
export const benchUri = env.MONGODB_URI.replace(/\/[^/?]+(\?|$)/, '/sensorgrid_bench$1');

export function arg(name: string, def: string): string {
  const i = process.argv.indexOf(`--${name}`);
  return i > 0 ? process.argv[i + 1] : def;
}

// CPU seconds used so far by a Docker container (cgroup v2).
export function containerCpu(name: string): number {
  const id = execFileSync('docker', ['inspect', name, '--format', '{{.Id}}']).toString().trim();
  const stat = readFileSync(`/sys/fs/cgroup/system.slice/docker-${id}.scope/cpu.stat`, 'utf8');
  return Number(/usage_usec (\d+)/.exec(stat)![1]) / 1e6;
}

// CPU seconds used so far by a process (user + system), from /proc.
export function pidCpu(pid: number): number {
  const fields = readFileSync(`/proc/${pid}/stat`, 'utf8').split(') ')[1].split(' ');
  return (Number(fields[11]) + Number(fields[12])) / 100; // utime, stime in clock ticks
}

export const PROFILES = ['A5-09-04', 'A5-02-05', 'A5-07-01', 'D5-00-01'] as const;

export function euridFor(i: number) {
  return (0x0b000000 + i).toString(16).toUpperCase().padStart(8, '0');
}

const DATA = 0x08;
const clamp = (b: number) => Math.max(0, Math.min(255, Math.round(b)));
const hex = (bytes: number[]) => Buffer.from(bytes.map(clamp)).toString('hex');

// A telegram as a gateway would publish it (same encoding as scripts/simulate.ts).
export function telegramFor(eurid: string, eep: string, at: Date, r: number) {
  switch (eep) {
    case 'A5-09-04':
      return { senderId: eurid, rorg: 'A5', data: hex([90 + r * 20, 45 + r * 40, 110 + r * 10, DATA]), rssi: -60, receivedAt: at.toISOString() };
    case 'A5-02-05':
      return { senderId: eurid, rorg: 'A5', data: hex([0, 0, 120 + r * 20, DATA]), rssi: -60, receivedAt: at.toISOString() };
    case 'A5-07-01':
      return { senderId: eurid, rorg: 'A5', data: hex([200, 0, r > 0.5 ? 200 : 20, DATA | 1]), rssi: -60, receivedAt: at.toISOString() };
    default:
      return { senderId: eurid, rorg: 'D5', data: hex([DATA | (r > 0.15 ? 1 : 0)]), rssi: -60, receivedAt: at.toISOString() };
  }
}

// A decoded reading as the ingest stores it.
export function readingFor(tenantId: unknown, i: number, at: Date, r: number) {
  const eep = PROFILES[i % PROFILES.length];
  const values =
    eep === 'A5-09-04'
      ? { humidityPct: 45 + Math.round(r * 100) / 10, co2Ppm: 450 + Math.round(r * 40) * 10, temperatureC: 21.6 + Math.round(r * 20) / 10 }
      : eep === 'A5-02-05'
        ? { temperatureC: 20 + Math.round(r * 30) / 10 }
        : eep === 'A5-07-01'
          ? { supplyV: 4, motion: r > 0.5 }
          : { closed: r > 0.15 };
  return { ts: at, meta: { tenantId, deviceId: euridFor(i), eep }, values, rssi: -50 - Math.round(r * 40), gatewayId: `gw-${(i % 3) + 1}` };
}

export function summary(xs: number[]) {
  const s = [...xs].sort((a, b) => a - b);
  return { min: s[0], median: s[Math.floor(s.length / 2)], max: s[s.length - 1] };
}
