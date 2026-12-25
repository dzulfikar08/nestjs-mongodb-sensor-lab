// Creates the shake game's tenant and commissions its device pool through the REST API:
// SHAKE_DEVICES devices, <prefix>0000 onwards, profile A5-3F-7F (src/shake/).
// Usage: SEED_API_URL=http://127.0.0.1:3000 SEED_ADMIN_TOKEN=… bun scripts/shake-setup.ts
// Safe to run again: with SHAKE_API_KEY set it uses that tenant instead of creating one,
// and devices that already exist are skipped (409). The tenant's API key is the only
// thing written to stdout (progress goes to stderr), so it can be piped straight into
// kubeseal without touching the disk (README, "Shake game").
import { poolEurids } from '../src/shake/game.js';

const base = process.env.SEED_API_URL ?? 'http://127.0.0.1:3000';
const devices = Number(process.env.SHAKE_DEVICES ?? 300);
const prefix = process.env.SHAKE_DEVICE_PREFIX ?? 'FFFE';
const say = (msg: string) => console.error(msg);

async function post(
  path: string,
  body: unknown,
  headers: Record<string, string>,
) {
  return fetch(base + path, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...headers },
    body: JSON.stringify(body),
  });
}

let apiKey = process.env.SHAKE_API_KEY;
if (!apiKey) {
  const admin = process.env.SEED_ADMIN_TOKEN;
  if (!admin)
    throw new Error(
      'set SEED_ADMIN_TOKEN (or SHAKE_API_KEY for an existing tenant)',
    );
  const res = await post(
    '/tenants',
    { name: 'Shake game' },
    { 'x-admin-token': admin },
  );
  if (!res.ok)
    throw new Error(`POST /tenants: ${res.status} ${await res.text()}`);
  const tenant = (await res.json()) as { id: string; apiKey: string };
  apiKey = tenant.apiKey;
  say(`created tenant ${tenant.id}`);
}

let created = 0;
let existing = 0;
for (const [i, eurid] of poolEurids(prefix, devices).entries()) {
  const res = await post(
    '/devices',
    {
      eurid,
      eep: 'A5-3F-7F',
      name: `Shake phone ${i + 1}`,
      location: 'Shake game',
    },
    { 'x-api-key': apiKey },
  );
  if (res.status === 409) existing++;
  else if (res.ok) created++;
  else
    throw new Error(
      `POST /devices ${eurid}: ${res.status} ${await res.text()}`,
    );
}
say(`${created} devices commissioned, ${existing} already there`);
console.log(apiKey);
