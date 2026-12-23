import { registerAs } from '@nestjs/config';
import { int } from './env.js';

// The hourly rollup of readings (src/readings/readings-rollup.ts).
export const rollupConfig = registerAs('rollup', () => ({
  // Recompute readings_hourly every N ms; 0 = off. Off by default, so the benchmarks run
  // as they were measured (no aggregation competing with their inserts); k8s sets it.
  // Off, `series` reads the raw readings for every range, as before.
  everyMs: int(process.env, 'ROLLUP_MS', 0),
  // Each run recomputes this many hours before the last one it finished, for readings
  // that arrive late (a gateway or broker backlog). Later than that, they reach the
  // raw readings but not the rollup.
  lateHours: int(process.env, 'ROLLUP_LATE_HOURS', 3, 1),
}));

export type RollupConfig = ReturnType<typeof rollupConfig>;
