#!/usr/bin/env bash
# Gateway-overlap matrix (bench/overlap.ts), two runs each.
set -euo pipefail
cd "$(dirname "$0")/.."
out=bench/results/overlap.jsonl
run() { node bench/overlap.ts "$@" | tee -a "$out"; }
for i in 1 2; do
  run --dedupe none
  run --dedupe memory
  run --dedupe memory --instances 2
  run --dedupe key --slot 1000
  run --dedupe key --slot 1000 --instances 2
  run --dedupe key --slot 10000 --instances 2
done
