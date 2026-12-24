// README exercise 9: event-loop delay of the process it's loaded into, for load tests.
// node --import ./scripts/loop-delay.mjs dist/main.js
// Every 5 s it appends {at, p50, p99, max} in ms to LOOP_DELAY_FILE (default
// /tmp/sensorgrid-loop-delay.jsonl), then resets. Nothing in the app imports it.
import { appendFileSync } from 'node:fs';
import { monitorEventLoopDelay } from 'node:perf_hooks';

const file = process.env.LOOP_DELAY_FILE ?? '/tmp/sensorgrid-loop-delay.jsonl';
// The histogram records the time between 10 ms timer ticks; minus 10 ms is the delay.
const RES_MS = 10;
const h = monitorEventLoopDelay({ resolution: RES_MS });
h.enable();
setInterval(() => {
  const ms = (ns) => Math.max(0, Math.round(ns / 1e4) / 100 - RES_MS);
  appendFileSync(
    file,
    JSON.stringify({
      at: Date.now(),
      p50: ms(h.percentile(50)),
      p99: ms(h.percentile(99)),
      max: ms(h.max),
    }) + '\n',
  );
  h.reset();
}, 5000).unref();
