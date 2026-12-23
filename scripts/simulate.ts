// Pretends to be gateways: publishes radio-sensor telegrams for the devices in
// .demo.json (DEMO_FILE overrides it). Usage: bun scripts/simulate.ts [telegramsPerSecond=20] [seconds=0 (forever)]
// Publishes to MQTT_URL from .env; SIM_MQTT_URL overrides it, e.g. RabbitMQ's MQTT plugin:
// SIM_MQTT_URL=mqtt://gateway:gateway@127.0.0.1:1886 bun run demo:sim 50
// The Kafka path reads Mosquitto through the bridge, so it needs no override.
// Also sends a few unknown-device, teach-in and garbage telegrams, like a real radio does.
import { readFileSync } from 'node:fs';
import { connect } from 'mqtt';

const env = Object.fromEntries(
  readFileSync('.env', 'utf8')
    .split('\n')
    .filter((l) => l.includes('=') && !l.startsWith('#'))
    .map((l) => [l.slice(0, l.indexOf('=')), l.slice(l.indexOf('=') + 1)]),
);
const demo = JSON.parse(
  readFileSync(process.env.DEMO_FILE || '.demo.json', 'utf8'),
) as {
  devices: { eurid: string; eep: string }[];
};
const rate = Number(process.argv[2] ?? 20);
const seconds = Number(process.argv[3] ?? 0);

const hex = (bytes: number[]) =>
  Buffer.from(
    bytes.map((b) => Math.max(0, Math.min(255, Math.round(b)))),
  ).toString('hex');
const DATA = 0x08; // LRN bit set = data telegram
const hour = () => new Date().getHours() + new Date().getMinutes() / 60;
const noise = (n: number) => (Math.random() - 0.5) * n;

// Each door or window's state. Usually a short open, now and then one left open for
// minutes: what the Flink job's door alert (DOOR_OPEN_ALERT_SECONDS) looks for.
const doors = new Map<string, { closed: boolean; until: number }>();
function doorClosed(eurid: string): boolean {
  const now = Date.now();
  let d = doors.get(eurid);
  if (!d || now >= d.until) {
    const closed = !(d?.closed ?? true);
    const forMs = closed
      ? 30_000 + Math.random() * 120_000
      : Math.random() < 0.2
        ? 120_000 + Math.random() * 300_000 // left open
        : 5_000 + Math.random() * 20_000;
    d = { closed, until: now + forMs };
    doors.set(eurid, d);
  }
  return d.closed;
}

// Inverse of the decoders in src/profiles/eep.ts
function encode(eep: string, eurid: string): { rorg: string; data: string } {
  const officeHours = hour() > 8 && hour() < 18;
  switch (eep) {
    case 'A5-02-05': {
      const tempC = 21 + 2 * Math.sin((hour() / 24) * 2 * Math.PI) + noise(0.5);
      return { rorg: 'A5', data: hex([0, 0, 255 - (tempC * 255) / 40, DATA]) };
    }
    case 'A5-09-04': {
      const co2 = (officeHours ? 800 : 450) + noise(150);
      return {
        rorg: 'A5',
        data: hex([
          (45 + noise(10)) * 2,
          co2 / 10,
          ((22 + noise(1)) * 255) / 51,
          DATA,
        ]),
      };
    }
    case 'A5-07-01': {
      const motion = Math.random() < (officeHours ? 0.6 : 0.05);
      return {
        rorg: 'A5',
        data: hex([200, 0, motion ? 200 : 20, DATA | 0x01]),
      };
    }
    default: {
      const closed = doorClosed(eurid);
      return { rorg: 'D5', data: hex([DATA | (closed ? 1 : 0)]) };
    }
  }
}

const url = process.env.SIM_MQTT_URL || env.MQTT_URL;
// SIM_MQTT_CA: a PEM CA file to trust, for an mqtts:// broker with the lab's own CA
// (the k3s Kafka path; README "Kafka and Flink" says where to get it).
const ca = process.env.SIM_MQTT_CA;
const client = connect(url, ca ? { ca: readFileSync(ca) } : {});
client.on('error', (err) => console.error(err.message));
client.on('connect', () => {
  console.log(
    `publishing to ${url.replace(/\/\/[^@/]*@/, '//***@')} at ${rate}/s for ${demo.devices.length} devices${seconds ? ` for ${seconds}s` : ''}`,
  );
  let sent = 0;
  let readings = 0; // telegrams that should end up as a stored reading
  // What INGEST_DEDUPE=key keeps: one reading per device, 1 s slot and payload.
  const keys = new Set<string>();
  const started = Date.now();
  const tick = setInterval(() => {
    for (let i = 0; i < rate / 10; i++) {
      const gateway = `gw-${(sent % 3) + 1}`;
      const roll = Math.random();
      let msg: object;
      if (roll < 0.01)
        msg = { senderId: 'DEADBEEF', rorg: 'A5', data: '00000008' }; // not commissioned
      else if (roll < 0.015)
        msg = { senderId: demo.devices[0].eurid, rorg: 'A5', data: '00000000' }; // teach-in
      else if (roll < 0.02)
        msg = { senderId: 42 }; // garbage
      else {
        const d = demo.devices[Math.floor(Math.random() * demo.devices.length)];
        const telegram = encode(d.eep, d.eurid);
        const now = new Date();
        readings++;
        keys.add(
          `${d.eurid}|${Math.floor(now.getTime() / 1000)}|${telegram.data}`,
        );
        msg = {
          senderId: d.eurid,
          ...telegram,
          rssi: -50 - Math.round(Math.random() * 40),
          receivedAt: now.toISOString(),
        };
      }
      client.publish(`gateways/${gateway}/telegrams`, JSON.stringify(msg), {
        qos: 1,
      });
      sent++;
    }
    if (seconds && Date.now() - started >= seconds * 1000) {
      clearInterval(tick);
      console.log(
        `sent ${sent}, ${readings} of them readings, ${keys.size} distinct by device, second and payload (what INGEST_DEDUPE=key keeps)`,
      );
      client.end();
    }
  }, 100);
});
