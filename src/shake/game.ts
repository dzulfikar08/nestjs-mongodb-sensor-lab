// The shake game's rules, apart from any socket, so they can be tested on their own.
// src/shake.ts wires them to Bun's WebSocket server, MQTT and the API.

// Earth's gravity: a phone at rest reads about this much, so it scores nothing.
export const GRAVITY = 9.81;
// The profile's scale (A5-3F-7F in src/profiles/eep.ts): one byte, 0..51 m/s².
export const MAX_MS2 = 51;

// The commissioned devices (scripts/shake-setup.ts): <prefix>0000, <prefix>0001, …
export function poolEurids(prefix: string, size: number): string[] {
  if (!/^[0-9A-F]{4}$/.test(prefix))
    throw new Error(`device prefix must be 4 hex digits, got "${prefix}"`);
  if (size > 0x10000) throw new Error('at most 65536 devices');
  return Array.from(
    { length: size },
    (_, i) => prefix + i.toString(16).toUpperCase().padStart(4, '0'),
  );
}

// One device per phone while it plays. Released devices go to the back of the line, so
// the next phone gets one whose last readings are older.
export class DevicePool {
  private readonly free: string[];
  constructor(eurids: string[]) {
    this.free = [...eurids];
  }
  get available() {
    return this.free.length;
  }
  acquire(): string | undefined {
    return this.free.shift();
  }
  release(eurid: string) {
    this.free.push(eurid);
  }
}

// Connections per client IP.
export class PerIpLimit {
  private readonly counts = new Map<string, number>();
  constructor(private readonly max: number) {}
  tryAdd(ip: string): boolean {
    const n = this.counts.get(ip) ?? 0;
    if (n >= this.max) return false;
    this.counts.set(ip, n + 1);
    return true;
  }
  remove(ip: string) {
    const n = (this.counts.get(ip) ?? 0) - 1;
    if (n <= 0) this.counts.delete(ip);
    else this.counts.set(ip, n);
  }
}

// A token bucket: `rate` a second on average, bursts up to `burst`.
export class TokenBucket {
  private tokens: number;
  private at: number;
  constructor(
    private readonly rate: number,
    private readonly burst: number,
    now = Date.now(),
  ) {
    this.tokens = burst;
    this.at = now;
  }
  take(now = Date.now()): boolean {
    this.tokens = Math.min(
      this.burst,
      this.tokens + ((now - this.at) / 1000) * this.rate,
    );
    this.at = now;
    if (this.tokens < 1) return false;
    this.tokens -= 1;
    return true;
  }
}

export interface Sample {
  accel: number; // mean acceleration over the window, m/s², gravity included
  peak: number; // its largest value
}

// What a phone sends each window: "mean,peak" in m/s². Anything else is null. Values
// are clamped to the profile's range, so a made-up 10,000 scores as much as a hard shake.
export function parseSample(text: string): Sample | null {
  if (text.length > 32) return null;
  const parts = text.split(',');
  if (parts.length !== 2) return null;
  const [accel, peak] = parts.map(Number);
  if (!Number.isFinite(accel) || !Number.isFinite(peak)) return null;
  if (accel < 0 || peak < 0) return null;
  const clamp = (n: number) => Math.min(n, MAX_MS2);
  return { accel: clamp(accel), peak: clamp(Math.max(peak, accel)) };
}

const byte = (ms2: number) =>
  Math.round((Math.min(ms2, MAX_MS2) * 255) / MAX_MS2);

// The telegram's 4 data bytes as hex: DB3 mean, DB2 peak, DB1 counter, DB0 0x08 (data).
export function encodeSample(s: Sample, seq: number): string {
  return [byte(s.accel), byte(s.peak), seq & 0xff, 0x08]
    .map((b) => b.toString(16).toUpperCase().padStart(2, '0'))
    .join('');
}

// What a gateway publishes (src/ingest/telegram.ts), as the shake gateway.
export function telegram(eurid: string, data: string, at: Date): string {
  return JSON.stringify({
    senderId: eurid,
    rorg: 'A5',
    data,
    receivedAt: at.toISOString(),
  });
}

// Points for one window: how far its peak went past gravity.
export const points = (s: Sample) => Math.max(0, s.peak - GRAVITY);

export interface Score {
  name: string;
  score: number;
  at: number;
}

// The best rounds since the pod started. Names are generated (names.ts), never typed
// by a player, so there is nothing to moderate.
export class Leaderboard {
  private top: Score[] = [];
  constructor(private readonly size = 10) {}
  // Returns the round's rank (1 = best), or undefined if it didn't make the board.
  add(s: Score): number | undefined {
    this.top.push(s);
    this.top.sort((a, b) => b.score - a.score || a.at - b.at);
    this.top = this.top.slice(0, this.size);
    const i = this.top.indexOf(s);
    return i === -1 ? undefined : i + 1;
  }
  get entries(): readonly Score[] {
    return this.top;
  }
}
