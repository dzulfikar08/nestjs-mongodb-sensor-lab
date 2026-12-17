#!/usr/bin/env bash
# Crash and ack-mode matrix (bench/crash.ts). Rewrites max_inflight_messages in
# infra/mosquitto.conf and restarts the broker between groups, then puts it back to 20.
set -euo pipefail
cd "$(dirname "$0")/.."
out=bench/results/crash.jsonl
inflight() {
  sed -i "s/^max_inflight_messages .*/max_inflight_messages $1/" infra/mosquitto.conf
  docker compose restart mqtt >/dev/null && sleep 2
}
run() { node bench/crash.ts "$@" | tee -a "$out"; }
inflight 20
for i in 1 2 3; do run --ack receipt --kill 0.5; done
for i in 1 2 3; do run --ack receipt --kill 0; done
inflight 20
run --ack after-write --kill 0 --total 1000
for n in 1000 5000 0; do
  inflight $n
  for i in 1 2 3; do run --ack after-write --kill 0; done
  for i in 1 2 3; do run --ack after-write --kill 0.5; done
done
inflight 20
