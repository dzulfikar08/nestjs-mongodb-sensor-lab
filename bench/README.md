# Benchmarks

The question: is NestJS + MongoDB a poor stack for sensor data? Each script measures one layer. Raw results are in `results/`, one JSON line per run.

**Machine:** a laptop with an AMD Ryzen 5 PRO 4650U (6 cores, 12 threads) and 30 GB RAM. Everything ran in Docker except the NestJS app and the bench scripts. Other containers (an OEE lab and SCADA demos) were running at the same time and used roughly 1.5 to 2 cores. So the absolute numbers are a bit noisy; compare rows with each other rather than with other machines.

**Versions:** MongoDB 8.3.18, Mosquitto 2.1.4, ClickHouse 26.11.15.10, Node 26.12.0, NestJS 12.7.1, Mongoose 9.13.6, MongoDB driver 7.9.1, mqtt.js 5.18.0.

CPU comes from each container's cgroup (`cpu.stat`) and from `/proc/<pid>/stat` for Node processes. It's measured over the timed window and reported in cores (CPU-seconds per second) or CPU-seconds per million readings.

## 1. MongoDB writes alone: `mongo-write.ts`, `run-writes.sh`

200,000 pre-built readings are inserted with `insertMany` (`ordered: false`). Each setup ran three times; the table shows the median, with the range in `results/writes.jsonl`. "Per commit" is `avgNumMeasurementsPerCommit` from `collStats`.

| Setup (1 writer, batch 1,000) | Time series | Per commit | Plain collection |
|---|---:|---:|---:|
| Readings spread over 10 devices | 87,479/s | 100 | 77,986/s |
| 100 devices | 39,705/s | 10 | 68,955/s |
| 1,000 devices | 6,718/s | 1 | 72,207/s |
| 10,000 devices | 6,815/s | 1 | 79,277/s |
| 1,000 devices, batch of 5,000 | 27,132/s | 5 | |
| 1,000 devices, batch of 20,000 | 58,128/s | 20 | |
| 1,000 devices, whole input sorted by device first | 82,856/s | 200 | |

At 1,000 devices the time-series runs had MongoDB at about one core (0.97 to 1.0); the plain runs used 0.54 to 0.64.

Parallel writers, 1,000 devices, time series:

| Writers | Readings/s | MongoDB cores |
|---:|---:|---:|
| 1 | 6,718 | 0.97 to 1.0 |
| 2 | 10,863 | 1.73 to 1.8 |
| 4 | 15,971 | 3.21 to 3.24 |
| 8 | 15,969 | 4.32 to 4.61 |
| 4, plain collection | 133,134 | 1.67 to 2.17 |

What it means: a time-series collection keeps one open bucket per `metaField` value (here per device). With one reading per device in a batch, every reading is a separate bucket update. MongoDB's [best practices](https://www.mongodb.com/docs/manual/core/timeseries/timeseries-best-practices/) say to batch documents with the same `metaField` together; this measures what it costs when you can't.

Checked and not the cause: the extra secondary index (7,177/s without it, at 1,000 devices).

## 2. Backlog drain through the whole service: `drain.ts`

With the ingest stopped, 200,000 telegrams from 1,000 devices (one per device per minute of simulated time) are queued in Mosquitto for the ingest's persistent session. The NestJS ingest is then started, and the timer runs from the first telegram received to the last batch written. Each run checks that exactly 200,000 telegrams arrived and 200,000 readings are in the time-series collection.

| Mode | Readings/s (3 runs) | Ingest (Node) | MongoDB | Mosquitto |
|---|---|---:|---:|---:|
| Direct to time series | 24,187 / 24,652 / 25,249 | 1.04 to 1.08 cores | 0.84 | 0.29 to 0.30 |
| Direct, each batch sorted by device | 23,261 / 24,325 / 24,802 | 1.03 to 1.08 | 0.83 to 0.88 | 0.28 to 0.29 |
| Landing collection, compacted afterwards | 25,478 / 25,540 / 26,874 | 1.11 to 1.12 | 0.78 to 0.85 | 0.30 to 0.31 |

The limit is the one Node thread. MongoDB has room. The batches grow on their own: while one insert is running, the next batch keeps filling, so "per commit" reached 10 to 11 readings even though the configured batch size is 500. The compaction of the landing runs took 6.6 to 6.7 s more (about 30,000 readings/s).

Publishing the backlog into Mosquitto (QoS 1, 4 connections) ran at 44,882 to 48,453 messages/s.

A CPU profile of the ingest during a drain (`node --cpu-prof`), by nearest library frame: writing MQTT PUBACKs (`mqtt-packet` `uncork`) 17 %, the ingest's own `handle` (JSON parse and checks) 9.5 %, device cache lookups 5.7 %, BSON serialisation and ObjectId generation about 10 %, decoding 4.6 %, garbage collection 4.8 %, the `debug` package (disabled, but still called) 3.9 %. MQTT has no cumulative acknowledgement, so one PUBACK per message stays.

## 3. Live traffic: `live.ts`

The ingest runs; a publisher sends 5,000 telegrams/s for 60 s, spread over 10,000 devices, so each device reports every 2 s. The table shows MongoDB CPU-seconds per million readings (two runs each). The landing row includes its compaction.

| Ingest setting | MongoDB CPU-s per million | MongoDB cores at 5,000/s |
|---|---|---:|
| Flush every 1 s (or 500 readings) | 218.6 / 222.7 | 1.05 to 1.07 |
| Same, batch sorted by device | 222.7 / 225.7 | 1.06 to 1.07 |
| Same, without the per-device "last seen" update | 180.3 / 180.9 | 0.89 to 0.90 |
| Landing collection + compaction | 207.3 / 209.7 | 0.75 during traffic |
| Flush every 10 s | 74.8 / 75.1 | 0.35 to 0.36 |
| Same, batch sorted by device | 85.5 / 85.6 | 0.39 |
| Same, without "last seen" | 56.7 / 61.4 | 0.27 to 0.29 |
| Flush every 60 s | 44.9 / 51.2 | 0.20 to 0.22 |
| Same, batch sorted by device | 34.4 / 35.0 | 0.16 |

The ingest itself used 72 to 87 CPU-s per million (116 to 118 in landing mode, compaction included), Mosquitto 21 to 23.

What matters is readings per device per flush: the flush window divided by how often a device reports. Here a device reports every 2 s, so a 60 s window holds 30 readings per device. A sensor that reports once a minute gives one reading per device even with a 60 s window. The cumulative "per commit" counter includes the 10,000 one-reading warm-up commits, so it under-states the window's grouping.

Why the landing collection lost: each compaction pass took 50,000 readings in arrival order, about 5 per device, and the readings were written twice.

## 4. Storage and queries: `storage.ts`

30 days of history: 1,000 devices, one reading each every 5 minutes, 8,640,000 readings. The same generated values went into a MongoDB time-series collection (granularity `minutes`), a plain MongoDB collection with an index on tenant, device and time, and a ClickHouse MergeTree table ordered by tenant, device and time. Data was loaded device by device, in time order, which is the best case for every store.

| | Data on disk | Index | Load time |
|---|---:|---:|---:|
| MongoDB time series | 18.9 MB | 1.1 MB | 89.5 s |
| MongoDB plain collection | 213.4 MB | 181.4 MB | 90.7 s |
| ClickHouse, default codecs, `Nullable` columns | 76.4 MB | | 42.2 s |
| ClickHouse, Delta/DoubleDelta/Gorilla + ZSTD codecs | 12.1 MB | | (copied from the table above) |

The timestamps are perfectly regular (every 300 s), which flatters delta encoding in both MongoDB and ClickHouse. In the default ClickHouse table, the timestamp column alone was 49.5 MB of the 76.4 MB.

Queries, median of 7 runs after one warm-up (min to max in `results/storage.json`):

| Query | Time series | Plain | ClickHouse (default table) |
|---|---:|---:|---:|
| One device, 30 days, hourly avg and max | 26.6 ms | 13.7 ms | 10.0 ms |
| All 250 air-quality devices, 30 days, daily average per device | 3,278 ms | 9,612 ms | 103 ms |
| One device, last 24 h, raw rows | 7.2 ms | 3.8 ms | 10.8 ms |

The first query's hourly averages are the same in MongoDB and ClickHouse, and the second returns the same number of rows from both MongoDB collections (`resultsAgree: true`).

## 5. Crashes and acknowledgements: `crash.ts`, `run-crash.sh`

Queue 200,000 telegrams (1,000 devices) for a persistent session, start the ingest, `kill -9` it once half are stored, start it again, and count. Every telegram has a unique (device, time), so `lost = total - distinct` and `duplicates = stored - distinct`. `INGEST_ACK=after-write` holds each PUBACK until its batch is in MongoDB. `run-crash.sh` rewrites `max_inflight_messages` in `infra/mosquitto.conf` and restarts the broker for each group, then sets it back to 20. Batch 500, flush 1 s. Three runs with a kill and three without for each row; the drain speed is from the runs without.

| Ack | Broker in-flight window | Drain, readings/s | Lost after kill | Duplicates after kill |
|---|---:|---:|---:|---:|
| On receipt | 20 | 25,400 / 25,883 / 25,947 | 21 / 31 / 26 | 0 |
| After write | 20 | 19 (1,000 readings only) | | |
| After write | 1,000 | 3,773 / 3,841 / 3,824 | 0 | 500 / 500 / 500 |
| After write | 5,000 | 11,145 / 11,401 / 11,036 | 0 | 3,976 / 500 / 4,494 |
| After write | 0 (no limit) | 32,258 / 33,080 / 33,223 | 0 | 194,694 / 195,404 / 194,683 |

- On receipt, the loss is whatever sat in the batch buffer at the kill; here it fired just after a flush.
- With no limit, every reading had been stored before the kill landed (`atKill.stored` = 200,000), but the broker had seen about 5,000 acks, so it redelivered the rest.

## 6. Several gateways hear each telegram: `overlap.ts`, `run-overlap.sh`

Live traffic: 20,000 devices, each every 30 s, 90 s per run (about 60,000 readings). Each reading is published by 1, 2 or 3 gateways (40/40/20 %, an assumption: 1.8 copies on average), each copy 0-250 ms late with its own `receivedAt`. Originals are counted by clustering each device's stored readings (gap > 5 s). Dedupe modes: `INGEST_DEDUPE=memory` (same payload from a device within 2 s, per instance) and `INGEST_DEDUPE=key` (claim `device|slot|values` in `readings_seen`, unique `_id`, TTL 1 h). Two instances share `$share/ingest/...`. Acks on receipt, flush 1 s. Two runs each.

| Dedupe | Instances | Duplicates per 100 readings | Lost | MongoDB CPU-s per million readings sent | Ingest CPU-s per million |
|---|---:|---:|---:|---:|---:|
| none | 1 | 80.37 / 80.55 | 0 | 699.4 / 698.9 | 557 / 560 |
| memory, 2 s | 1 | 0 / 0 | 0 | 655.7 / 657.2 | 556 / 553 |
| memory, 2 s | 2 | 35.21 / 35.00 | 0 | 952.6 / 948.7 | 983 / 967 |
| key, 1 s slot | 1 | 5.80 / 5.76 | 0 | 770.0 / 726.5 | 613 / 556 |
| key, 1 s slot | 2 | 5.73 / 5.78 | 0 | 997.6 / 947.0 | 973 / 966 |
| key, 10 s slot | 2 | 0.61 / 0.57 | 0 | 971.5 / 967.5 | 987 / 993 |

CPU per million is high because the rate is low (about 670 readings/s, one write per second); compare rows, not with section 3. Two instances cost more in total than one at this rate.

## Mistakes in the harness, kept for the record

- `results/discarded.jsonl` holds runs that were set aside. Four sorted drains are there; three of them ended early because Mosquitto had kept queueing live-test telegrams for the drain's offline persistent session; the next drain got that stale backlog first and counted it toward "done" (the fourth was complete but set aside with them). `drain.ts` now clears the session first and fails unless it received and stored exactly what it published.
- The three discarded live runs marked "raw-driver insert race" were thrown out on a wrong guess about that same problem. Live runs don't use the persistent session, and their reruns match (220.8 vs 222.7/225.7, 76.5 vs 85.5/85.6, 34.2 vs 34.4/35.0).
- The first crash matrix (in `discarded.jsonl`, marked "before the device-lookup fix") ran before a bug fix in the ingest: the device cache stored the lookup result, so every telegram that arrived before a device's first lookup returned sent its own query. With acks held, the broker floods the ingest at startup, and after-write drains crawled. The cache now holds the pending query. That matrix also killed on "received" instead of "stored".
