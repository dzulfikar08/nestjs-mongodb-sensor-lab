// The shake game (README, "Shake game"), a process of its own (dist/shake.js in the image):
// a public page where a phone becomes a sensor for 20 seconds. It is the only part of the
// lab open to the internet, so it is built to be boring to attack:
// - it serves four fixed things (the page, its script and style, a WebSocket) and /health;
// - it holds no database password: it publishes telegrams to RabbitMQ as a user that may
//   publish to gateways/shake/telegrams and nothing else, and reads its own tenant's
//   device list from the API with that tenant's key;
// - nothing a player sends is shown to anyone: two numbers per message, clamped; names
//   are generated;
// - every resource is capped: phones (the device pool), messages per phone, connections
//   per IP, watchers, message size, telegrams waiting for RabbitMQ.
// Its network policy (k8s/components/shake) lets only the tunnel connector reach it, and
// it reach only RabbitMQ's MQTT port and the API.
import { hostname } from 'node:os';
import type { Server, ServerWebSocket } from 'bun';
import { connect } from 'mqtt';
import { shakeConfig } from './config/shake.config.js';
import {
  DevicePool,
  Leaderboard,
  PerIpLimit,
  TokenBucket,
  encodeSample,
  parseSample,
  points,
  poolEurids,
  telegram,
} from './shake/game.js';
import { randomName } from './shake/names.js';
import { CSS, HTML, JS } from './shake/page.js';

const config = shakeConfig();
const TOPIC = 'gateways/shake/telegrams';
// Telegrams published but not yet confirmed by RabbitMQ. Past this, new ones are dropped
// (and counted) instead of piling up in memory while the broker is slow.
const MAX_OUTSTANDING = 5000;
// After a round, the socket stays open this long so the page can show the last readings
// reaching MongoDB (the API is polled every SHAKE_POLL_MS).
const LINGER_MS = 3 * config.pollMs + 2000;
// A player who sends nothing for this long (no motion sensor, tab in the background) leaves.
const IDLE_MS = 5000;
// The counter in each telegram is one byte (A5-3F-7F); a round must not wrap it, or the
// page couldn't tell which of its readings MongoDB has.
const MAX_SEQ = 255;
// A phone's messages arrive in clumps on a mobile network (and through a port-forward:
// 3 s of burst let them through where 1 s dropped one in ten), so each phone may send
// hz × 1.1 a second on average and bursts of 3 seconds' worth.
const RATE = config.hz * 1.1;
const BURST = config.hz * 3;
const roundSamples = Math.ceil((config.roundMs / 1000) * RATE) + BURST;
if (roundSamples > MAX_SEQ)
  throw new Error(
    `SHAKE_ROUND_MS × SHAKE_HZ allows up to ${roundSamples} telegrams a round; the counter holds ${MAX_SEQ}`,
  );

const log = (msg: string, extra: Record<string, unknown> = {}) =>
  console.log(JSON.stringify({ at: new Date().toISOString(), msg, ...extra }));

type Player = {
  role: 'play';
  ip: string;
  eurid: string;
  name: string;
  started: number;
  lastMsg: number;
  seq: number;
  score: number;
  sent: number;
  bucket: TokenBucket;
  drops: number;
  recent: number[]; // points in the current second, for "shaking now"
  finishedAt?: number;
  storedSeq: number | null; // the counter of the newest reading MongoDB has
  storedAt: number; // that reading's time, epoch ms
  lagMs: number;
};
type Watcher = { role: 'watch'; ip: string; refused?: string };
type Conn = Player | Watcher;
type Socket = ServerWebSocket<Conn>;

const pool = new DevicePool(poolEurids(config.devicePrefix, config.devices));
const perIp = new PerIpLimit(config.perIp);
const board = new Leaderboard(10);
const players = new Map<string, Socket>(); // by device
let watchers = 0;
const counters = {
  published: 0,
  acked: 0,
  failed: 0,
  dropped: { offline: 0, backpressure: 0, rate: 0, invalid: 0 },
  refused: { origin: 0, ip: 0, full: 0, watchers: 0 },
  rounds: 0,
  pollFailures: 0,
};
let outstanding = 0;
let generation = 0;

const mqtt = connect(config.mqttUrl, {
  clientId: `shake-${hostname()}`,
  username: config.mqttUsername,
  password: config.mqttPassword,
  clean: true,
  reconnectPeriod: 2000,
  queueQoSZero: false,
});
mqtt.on('connect', () => log(`connected to ${config.mqttUrl}`));
mqtt.on('error', (err) => log(`mqtt: ${err.message}`));
// Telegrams in flight on a lost connection may never be confirmed: start counting afresh.
mqtt.on('close', () => {
  generation++;
  outstanding = 0;
});

function publish(p: Player, data: string) {
  if (!mqtt.connected) return void counters.dropped.offline++;
  if (outstanding >= MAX_OUTSTANDING)
    return void counters.dropped.backpressure++;
  const gen = generation;
  outstanding++;
  counters.published++;
  p.sent++;
  mqtt.publish(
    TOPIC,
    telegram(p.eurid, data, new Date()),
    { qos: 1 },
    (err) => {
      if (gen !== generation) return;
      outstanding--;
      if (err) counters.failed++;
      else counters.acked++;
    },
  );
}

// Security headers for every response. The page needs nothing from anywhere else.
const HEADERS = {
  'content-security-policy':
    "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
  'x-content-type-options': 'nosniff',
  'referrer-policy': 'no-referrer',
  'permissions-policy':
    'accelerometer=(self), gyroscope=(), camera=(), microphone=(), geolocation=()',
  'cross-origin-opener-policy': 'same-origin',
  'cross-origin-resource-policy': 'same-origin',
};
const respond = (
  body: string | null,
  status: number,
  type = 'text/plain; charset=utf-8',
) =>
  new Response(body, {
    status,
    headers: {
      ...HEADERS,
      'content-type': type,
      'cache-control': status === 200 ? 'public, max-age=300' : 'no-store',
    },
  });

function clientIp(req: Request, server: Server<Conn>): string {
  // Set by Cloudflare at its edge, overwriting what a client sent; the tunnel is the only
  // way in (network policy), so it can be trusted here.
  return (
    req.headers.get('cf-connecting-ip') ??
    server.requestIP(req)?.address ??
    'unknown'
  );
}

function upgrade(
  req: Request,
  url: URL,
  server: Server<Conn>,
): Response | undefined {
  if (config.origin && req.headers.get('origin') !== config.origin) {
    counters.refused.origin++;
    return respond('forbidden', 403);
  }
  const ip = clientIp(req, server);
  if (!perIp.tryAdd(ip)) {
    counters.refused.ip++;
    return respond('too many connections from your address', 429);
  }
  let data: Conn;
  if (url.searchParams.get('role') === 'play') {
    const eurid = pool.acquire();
    if (eurid) {
      const now = Date.now();
      data = {
        role: 'play',
        ip,
        eurid,
        name: randomName(),
        started: now,
        lastMsg: now,
        seq: 0,
        score: 0,
        sent: 0,
        bucket: new TokenBucket(RATE, BURST, now),
        drops: 0,
        recent: [],
        storedSeq: null,
        storedAt: 0,
        lagMs: 0,
      };
    } else {
      counters.refused.full++;
      data = {
        role: 'watch',
        ip,
        refused:
          'The game is full right now. Watch, and try again in a minute.',
      };
    }
  } else data = { role: 'watch', ip };
  if (data.role === 'watch' && watchers >= config.maxWatchers) {
    perIp.remove(ip);
    counters.refused.watchers++;
    return respond('too many watchers, try again later', 503);
  }
  if (server.upgrade(req, { data })) return undefined;
  perIp.remove(ip);
  if (data.role === 'play') pool.release(data.eurid);
  return respond('expected a WebSocket', 400);
}

const server = Bun.serve<Conn>({
  port: config.port,
  fetch(req, server) {
    if (req.method !== 'GET' && req.method !== 'HEAD')
      return respond('method not allowed', 405);
    const url = new URL(req.url);
    switch (url.pathname) {
      case '/':
        return respond(HTML, 200, 'text/html; charset=utf-8');
      case '/app.js':
        return respond(JS, 200, 'text/javascript; charset=utf-8');
      case '/app.css':
        return respond(CSS, 200, 'text/css; charset=utf-8');
      case '/health':
        return respond('ok', 200);
      case '/ws':
        return upgrade(req, url, server);
      default:
        return respond('not found', 404);
    }
  },
  websocket: {
    // "mean,peak" is under 16 bytes; nothing a client legitimately sends is bigger.
    maxPayloadLength: 64,
    idleTimeout: 30,
    // A client that doesn't read its updates is dropped instead of buffered for.
    backpressureLimit: 64 * 1024,
    closeOnBackpressureLimit: true,
    perMessageDeflate: false,
    open(ws) {
      const c = ws.data;
      ws.subscribe('state');
      if (c.role === 'play') {
        players.set(c.eurid, ws);
        ws.send(
          JSON.stringify({
            type: 'hello',
            name: c.name,
            hz: config.hz,
            roundMs: config.roundMs,
          }),
        );
      } else {
        watchers++;
        if (c.refused)
          ws.send(JSON.stringify({ type: 'refused', text: c.refused }));
      }
    },
    message(ws, msg) {
      const p = ws.data;
      if (p.role !== 'play' || p.finishedAt) return;
      const now = Date.now();
      if (!p.bucket.take(now)) {
        counters.dropped.rate++;
        // Far more than the page ever sends: not the page.
        if (++p.drops > 10 * config.hz) ws.close(1008, 'too many messages');
        return;
      }
      const sample = typeof msg === 'string' ? parseSample(msg) : null;
      if (!sample || p.seq > MAX_SEQ) return void counters.dropped.invalid++;
      p.lastMsg = now;
      p.score += points(sample);
      p.recent.push(points(sample));
      publish(p, encodeSample(sample, p.seq++));
    },
    close(ws) {
      const c = ws.data;
      perIp.remove(c.ip);
      if (c.role === 'play') {
        players.delete(c.eurid);
        pool.release(c.eurid);
      } else watchers--;
    },
  },
});

function finish(ws: Socket, p: Player, now: number) {
  p.finishedAt = now;
  counters.rounds++;
  const score = Math.round(p.score);
  const rank =
    score > 0 ? board.add({ name: p.name, score, at: now }) : undefined;
  ws.send(JSON.stringify({ type: 'done', score, rank: rank ?? null }));
}

// Once a second: end rounds, drop idle players, send everyone the totals.
let lastPublished = 0;
setInterval(() => {
  const now = Date.now();
  const live: { name: string; v: number }[] = [];
  let shaking = 0;
  for (const ws of players.values()) {
    const p = ws.data as Player;
    if (p.finishedAt) {
      if (now - p.finishedAt >= LINGER_MS) ws.close(1000, 'round over');
      continue;
    }
    if (now - p.started >= config.roundMs) {
      finish(ws, p, now);
      continue;
    }
    if (now - p.lastMsg > IDLE_MS) {
      ws.close(1000, 'idle');
      continue;
    }
    shaking++;
    if (p.recent.length)
      live.push({
        name: p.name,
        v: p.recent.reduce((a, b) => a + b, 0) / p.recent.length,
      });
    p.recent = [];
  }
  for (const ws of players.values()) {
    const p = ws.data as Player;
    ws.send(
      JSON.stringify({
        type: 'you',
        score: Math.round(p.score),
        sent: p.sent,
        storedSeq: p.storedSeq,
        lagMs: p.lagMs,
      }),
    );
  }
  live.sort((a, b) => b.v - a.v);
  server.publish(
    'state',
    JSON.stringify({
      type: 'state',
      players: shaking,
      watchers,
      rate: counters.published - lastPublished,
      sent: counters.published,
      live: live
        .slice(0, 10)
        .map((l) => ({ name: l.name, v: Math.round(l.v * 10) / 10 })),
      top: board.entries.map((s) => ({ name: s.name, score: s.score })),
    }),
  );
  lastPublished = counters.published;
}, 1000);

// What MongoDB has: the ingest sets a device's lastSeenAt and lastValues only after its
// reading is stored, so the newest stored counter per phone comes from the database.
type DeviceRow = {
  eurid: string;
  lastSeenAt?: string;
  lastValues?: Record<string, number | boolean>;
};
async function pollStored() {
  if (players.size === 0) return;
  const now = Date.now();
  for (let offset = 0; offset < config.devices; offset += 1000) {
    const res = await fetch(
      `${config.apiUrl}/devices?limit=1000&offset=${offset}`,
      {
        headers: { 'x-api-key': config.apiKey },
        signal: AbortSignal.timeout(1500),
      },
    );
    if (!res.ok) throw new Error(`GET /devices: ${res.status}`);
    for (const d of (await res.json()) as DeviceRow[]) {
      const ws = players.get(d.eurid);
      const seq = d.lastValues?.seq;
      if (!ws || !d.lastSeenAt || typeof seq !== 'number') continue;
      const p = ws.data as Player;
      const at = Date.parse(d.lastSeenAt);
      // Only this round's readings: the device had other players before.
      if (at < p.started || at <= p.storedAt) continue;
      Object.assign(p, {
        storedSeq: seq,
        storedAt: at,
        lagMs: Math.max(0, now - at),
      });
    }
  }
}
setInterval(
  () =>
    void pollStored().catch((err: Error) => {
      counters.pollFailures++;
      log(`poll: ${err.message}`);
    }),
  config.pollMs,
);

// Prometheus, on its own port: the tunnel only forwards SHAKE_PORT.
const metrics = Bun.serve({
  port: config.metricsPort,
  fetch(req) {
    if (new URL(req.url).pathname !== '/metrics')
      return new Response('not found', { status: 404 });
    const lines = [
      gauge(
        'shake_players',
        'Phones playing now (each holds a pool device).',
        players.size,
      ),
      gauge(
        'shake_devices',
        'Devices in the pool: the most phones at once.',
        config.devices,
      ),
      gauge('shake_watchers', 'Watching sockets now.', watchers),
      gauge(
        'shake_mqtt_connected',
        '1 while connected to RabbitMQ.',
        mqtt.connected ? 1 : 0,
      ),
      gauge(
        'shake_outstanding',
        'Telegrams published, not yet confirmed by RabbitMQ.',
        outstanding,
      ),
      counter(
        'shake_telegrams_published_total',
        'Telegrams published to RabbitMQ.',
        counters.published,
      ),
      counter(
        'shake_telegrams_acked_total',
        'Telegrams RabbitMQ confirmed (QoS 1).',
        counters.acked,
      ),
      counter(
        'shake_telegrams_failed_total',
        'Telegrams RabbitMQ refused.',
        counters.failed,
      ),
      counter(
        'shake_rounds_total',
        'Rounds played to the end.',
        counters.rounds,
      ),
      counter(
        'shake_poll_failures_total',
        'Failed reads of the device list from the API.',
        counters.pollFailures,
      ),
      '# HELP shake_samples_dropped_total Samples from phones not published, by reason.',
      '# TYPE shake_samples_dropped_total counter',
      ...Object.entries(counters.dropped).map(
        ([r, n]) => `shake_samples_dropped_total{reason="${r}"} ${n}`,
      ),
      '# HELP shake_connections_refused_total Connections refused, by reason.',
      '# TYPE shake_connections_refused_total counter',
      ...Object.entries(counters.refused).map(
        ([r, n]) => `shake_connections_refused_total{reason="${r}"} ${n}`,
      ),
    ];
    return new Response(lines.join('\n') + '\n', {
      headers: { 'content-type': 'text/plain; version=0.0.4' },
    });
  },
});
function gauge(name: string, help: string, v: number) {
  return `# HELP ${name} ${help}\n# TYPE ${name} gauge\n${name} ${v}`;
}
function counter(name: string, help: string, v: number) {
  return `# HELP ${name} ${help}\n# TYPE ${name} counter\n${name} ${v}`;
}

log(`serving on ${config.port}, metrics on ${config.metricsPort}`, {
  devices: config.devices,
  hz: config.hz,
  roundMs: config.roundMs,
});

const stop = () => {
  void server.stop(true);
  void metrics.stop(true);
  mqtt.end(false, {}, () => process.exit(0));
};
process.on('SIGTERM', stop);
process.on('SIGINT', stop);
