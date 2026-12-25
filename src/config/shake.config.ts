import { registerAs } from '@nestjs/config';
import { int, optional, required } from './env.js';

// The shake game (src/shake.ts): a public page where phones become sensors. Its limits
// are what keep a crowd from overloading the cluster it shares with production: at most
// devices × hz telegrams a second, whatever happens on social media.
export const shakeConfig = registerAs('shake', () => {
  const devices = int(process.env, 'SHAKE_DEVICES', 300, 1);
  const hz = int(process.env, 'SHAKE_HZ', 10, 1);
  return {
    // The page and the WebSocket. The tunnel connector is the only thing that reaches it.
    port: int(process.env, 'SHAKE_PORT', 8080, 1),
    // GET /metrics for Prometheus, on its own port so the tunnel never serves it.
    metricsPort: int(process.env, 'SHAKE_METRICS_PORT', 9091, 1),
    // RabbitMQ's MQTT plugin, as a user that may publish to gateways/shake/telegrams only.
    mqttUrl: required(process.env, 'SHAKE_MQTT_URL'),
    mqttUsername: required(process.env, 'SHAKE_MQTT_USERNAME'),
    mqttPassword: required(process.env, 'SHAKE_MQTT_PASSWORD'),
    // The API, with the game tenant's key: it reads the pool's last-seen times, which
    // the ingest sets only after a reading is in MongoDB.
    apiUrl:
      optional(process.env, 'SHAKE_API_URL') ?? 'http://sensorgrid-api:3000',
    apiKey: required(process.env, 'SHAKE_API_KEY'),
    pollMs: int(process.env, 'SHAKE_POLL_MS', 2000, 500),
    // The pool: SHAKE_DEVICES devices commissioned as <prefix>0000, <prefix>0001, …
    // (scripts/shake-setup.ts). One phone holds one device while it plays, so this is
    // also the most phones at once.
    devicePrefix: optional(process.env, 'SHAKE_DEVICE_PREFIX') ?? 'FFFE',
    devices,
    // Telegrams a second each phone sends (the page's window is 1000 / hz ms).
    hz,
    roundMs: int(process.env, 'SHAKE_ROUND_MS', 20_000, 1000),
    // Players and watchers per client IP. Behind Cloudflare the IP is CF-Connecting-IP,
    // which only the tunnel can set: nothing else reaches the pod.
    perIp: int(process.env, 'SHAKE_PER_IP', 4, 1),
    maxWatchers: int(process.env, 'SHAKE_MAX_WATCHERS', 2000, 0),
    // Set in production: a WebSocket from any other page is refused.
    origin: optional(process.env, 'SHAKE_ORIGIN'),
  };
});

export type ShakeConfig = ReturnType<typeof shakeConfig>;
