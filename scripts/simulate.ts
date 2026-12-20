// Pretends to be gateways: publishes radio-sensor telegrams for the devices in
// .demo.json. Usage: node scripts/simulate.ts [telegramsPerSecond=20] [seconds=0 (forever)]
// Also sends a few unknown-device, teach-in and garbage telegrams, like a real radio does.
import { readFileSync } from 'node:fs';
import { connect } from 'mqtt';

const env = Object.fromEntries(
  readFileSync('.env', 'utf8')
    .split('\n')
    .filter((l) => l.includes('=') && !l.startsWith('#'))
    .map((l) => [l.slice(0, l.indexOf('=')), l.slice(l.indexOf('=') + 1)]),
);
const demo = JSON.parse(readFileSync('.demo.json', 'utf8')) as {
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

// Inverse of the decoders in src/profiles/eep.ts
function encode(eep: string): { rorg: string; data: string } {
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
      const closed = Math.random() < 0.85;
      return { rorg: 'D5', data: hex([DATA | (closed ? 1 : 0)]) };
    }
  }
}

const client = connect(env.MQTT_URL);
client.on('connect', () => {
  console.log(
    `publishing ${rate}/s for ${demo.devices.length} devices${seconds ? ` for ${seconds}s` : ''}`,
  );
  let sent = 0;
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
        msg = {
          senderId: d.eurid,
          ...encode(d.eep),
          rssi: -50 - Math.round(Math.random() * 40),
          receivedAt: new Date().toISOString(),
        };
      }
      client.publish(`gateways/${gateway}/telegrams`, JSON.stringify(msg), {
        qos: 1,
      });
      sent++;
    }
    if (seconds && Date.now() - started >= seconds * 1000) {
      clearInterval(tick);
      console.log(`sent ${sent}`);
      client.end();
    }
  }, 100);
});
