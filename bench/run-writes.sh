#!/usr/bin/env bash
# Write-path matrix: each setup three times. Output: bench/results/writes.jsonl
set -euo pipefail
cd "$(dirname "$0")/.."
out=bench/results/writes.jsonl
: > "$out"
run() { for i in 1 2 3; do node bench/mongo-write.ts "$@" --total 200000 | tee -a "$out"; done; }
for d in 10 100 1000 10000; do
  run --kind ts --devices "$d" --writers 1 --batch 1000
  run --kind plain --devices "$d" --writers 1 --batch 1000
done
run --kind ts --devices 1000 --writers 1 --batch 1000 --presort
for b in 5000 20000; do run --kind ts --devices 1000 --writers 1 --batch "$b"; done
for w in 2 4 8; do run --kind ts --devices 1000 --writers "$w" --batch 1000; done
run --kind plain --devices 1000 --writers 4 --batch 1000
