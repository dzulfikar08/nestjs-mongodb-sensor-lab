#!/usr/bin/env bash
# Reruns of the sorted-flush setups after the insert-race fix.
set -euo pipefail
cd "$(dirname "$0")/.."
for a in "--flush 1000 --batch 500" "--flush 10000 --batch 100000" "--flush 60000 --batch 1000000"; do
  for i in 1 2; do node bench/live.ts --mode direct $a --rate 5000 --devices 10000 --secs 60 | tee -a bench/results/live.jsonl; done
done
for i in 1 2 3; do node bench/drain.ts --mode direct --total 200000 --devices 1000 | tee -a bench/results/drain.jsonl; done
