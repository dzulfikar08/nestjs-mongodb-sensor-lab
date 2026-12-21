// Creates a demo tenant and commissions a building's worth of sensors through
// the REST API, then saves the API key and device list to .demo.json (DEMO_FILE
// overrides it, e.g. one file per environment).
// Usage: bun scripts/seed.ts [devices=40]
// Talks to 127.0.0.1:$PORT with ADMIN_TOKEN, both from .env. SEED_API_URL and
// SEED_ADMIN_TOKEN override them (e.g. a kubectl port-forward to the prod namespace).
import { readFileSync, writeFileSync } from 'node:fs';

const env = Object.fromEntries(
  readFileSync('.env', 'utf8')
    .split('\n')
    .filter((l) => l.includes('=') && !l.startsWith('#'))
    .map((l) => [l.slice(0, l.indexOf('=')), l.slice(l.indexOf('=') + 1)]),
);
const base = process.env.SEED_API_URL || `http://127.0.0.1:${env.PORT ?? 3000}`;
const count = Number(process.argv[2] ?? 40);
const demoFile = process.env.DEMO_FILE || '.demo.json';
const profiles = ['A5-09-04', 'A5-02-05', 'A5-07-01', 'D5-00-01'];
const kinds: Record<string, string> = {
  'A5-09-04': 'Air quality',
  'A5-02-05': 'Temperature',
  'A5-07-01': 'Occupancy',
  'D5-00-01': 'Window contact',
};

async function call<T>(
  path: string,
  body: unknown,
  headers: Record<string, string>,
): Promise<T> {
  const res = await fetch(base + path, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...headers },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error(`${path}: ${res.status} ${await res.text()}`);
  return (await res.json()) as T;
}

const tenant = await call<{ id: string; apiKey: string }>(
  '/tenants',
  { name: 'Demo Offices' },
  { 'x-admin-token': process.env.SEED_ADMIN_TOKEN || env.ADMIN_TOKEN },
);
const devices: { eurid: string; eep: string }[] = [];
const prefix = Math.floor(Math.random() * 0xffff);
for (let i = 0; i < count; i++) {
  const eep = profiles[i % profiles.length];
  const eurid = (((prefix << 16) | i) >>> 0)
    .toString(16)
    .toUpperCase()
    .padStart(8, '0');
  await call<unknown>(
    '/devices',
    {
      eurid,
      eep,
      name: `${kinds[eep]} ${Math.floor(i / profiles.length) + 1}`,
      location: `Floor ${(i % 3) + 1}`,
    },
    { 'x-api-key': tenant.apiKey },
  );
  devices.push({ eurid, eep });
}
writeFileSync(
  demoFile,
  JSON.stringify({ apiKey: tenant.apiKey, devices }, null, 2),
);
console.log(
  `tenant ${tenant.id}, ${devices.length} devices; API key saved in ${demoFile}`,
);
console.log(`try: curl -H "x-api-key: ${tenant.apiKey}" ${base}/devices`);
