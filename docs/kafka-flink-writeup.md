# MQTT, Kafka and Flink on a NestJS sensor platform: technical write-up

**Dzulfikar Ats Tsauri** · 21 December 2026

Code: <https://github.com/dzulfikar08/nestjs-mongodb-sensor-lab> (the README's "Kafka and Flink" section is the reference; this document explains the decisions and the measurements).

Every number below comes from the repository at commit `55d09a4`: the benchmark script `scripts/bench-kafka.ts`, its raw results in `docs/results/kafka.jsonl` (one JSON line per run), and the checks recorded in the README. Code excerpts are copied from that commit with their line numbers; `// …` marks lines I left out.

## 1. What it is and why I built it

sensorgrid is a learning lab for one question: does a NestJS + MongoDB service hold up for data from battery-free radio sensors? Sensors send short telegrams, gateways hear them and publish them over MQTT, the service decodes each telegram by its equipment profile (EEP), stores readings in a MongoDB time-series collection, and serves them through a multi-tenant REST API. Two blog posts measured that path (MQTT straight into NestJS) and its duplicate problem.

This write-up covers the third ingest path I added: **MQTT at the edge, Kafka as the log in the middle, Flink for stream processing**. It's the shape a device-data platform grows into once several systems need the same telemetry: storage, alerting, analytics, reprocessing. Concretely:

- an MQTT-to-Kafka bridge, keyed by the sensor's radio ID (EURID);
- the NestJS ingest as a Kafka consumer group, committing offsets only for telegrams that are stored;
- the decoded readings published to a second topic;
- a Flink job (Java 21, Flink 2.3) that computes per-room statistics over time windows and raises an alert when a door stays open too long, on event time;
- the results stored back in MongoDB and served by the API, tenant-scoped like everything else.

Size: about 1,250 lines of TypeScript for the bridge, the Kafka consumers, the publisher and the results API; 628 lines of Java for the job and 265 for its tests; 614 lines of Kubernetes manifests for its namespace. It runs locally with `docker compose --profile kafka` and in its own namespace on a single-node k3s in my home lab. Production stays on the RabbitMQ path, and the default MQTT path the blog posts measured is unchanged.

## 2. Architecture

```
gateway ──MQTT──▶ Mosquitto ──$share/kafka-bridge──▶ MQTT-to-Kafka bridge (2 replicas)
                                                       │  key = EURID, header gateway; MQTT ack after Kafka's
                                                       ▼
                                      topic sensorgrid.telegrams (6 partitions, 7 days)
                                                       │  consumer group sensorgrid-ingest
                                                       ▼
            KafkaConsumer ──▶ TelegramProcessor (decode, batch) ──▶ MongoDB readings
                                                       │  then, before the offsets are committed:
                                                       ▼
                                      topic sensorgrid.readings (decoded, keyed by device)
                                                       │  consumer group sensorgrid-flink
                       Flink job: drop repeats ─┬─▶ room stats per window ──▶ sensorgrid.room-stats
                                                └─▶ door open too long ────▶ sensorgrid.alerts
                                                       │  consumer group sensorgrid-results
                                                       ▼
            StreamResultsConsumer ──▶ MongoDB room_stats, alerts ──▶ GET /rooms/stats, GET /alerts
```

The choices, and what each one costs:

- **A bridge, because Kafka has no MQTT listener.** Gateways speak MQTT and should keep doing so. In production I'd use a Kafka Connect MQTT source or the broker's own Kafka integration (EMQX, HiveMQ). Here it's about 100 lines (`src/bridge/mqtt-kafka-bridge.ts`), written to make the acknowledgement chain visible. It's a second entry point in the same image (`dist/bridge.js`), so there's one build and one set of dependencies.
- **Everything keyed by device.** One device's telegrams land on one partition, so they stay in order, and every consumer group sees them in order. The price: parallelism is capped by the partition count (6 here), and a busy device can't be split. Section 7.4 shows a less obvious cost.
- **The ingest stays the same code.** Kafka is a third source for the same `TelegramProcessor` the MQTT and AMQP paths use: parse, look up the device, decode, batch, write. Only the consumer around it differs.
- **Readings published by the ingest, not decoded again in Flink.** The device registry (which tenant, which profile, which room) lives in MongoDB. Decoding in Flink would mean streaming the registry into Kafka and joining it there; publishing what the ingest already decoded keeps one decoder. The cost is a second topic and a publish on the hot path (section 7.1: about a fifth of drain throughput).
- **Flink rather than Kafka Streams.** Both would do. Flink runs as its own cluster (a JobManager and TaskManagers), Kafka Streams as a library inside a JVM service. I picked Flink because event-time windows, keyed timers and checkpointed state are its core, and because it's the stack I expected to meet.
- **Results come back through Kafka.** The job doesn't write to MongoDB itself: the app already owns that schema and the tenant scoping, and a results topic lets other consumers (alerting, a dashboard) read the same output.

## 3. Acknowledgements: no step lets go before the next one has the telegram

The property I wanted: a crash anywhere loses nothing, and the only price is duplicates, which are dropped later.

### 3.1 MQTT to Kafka

mqtt.js acknowledges a QoS 1 message as soon as it has read it. The bridge holds each acknowledgement until Kafka (idempotent producer, `acks=all`) has the telegram. mqtt.js has no option for that, so this wraps its packet writer, the same trick the MQTT ingest uses for `INGEST_ACK=after-write`:

```ts
// src/common/mqtt-acks.ts (lines 15–34)
export function holdAcks(
  client: MqttClient,
  pending: Map<number, Promise<void>>,
) {
  const raw = client as unknown as {
    _sendPacket: (packet: Packet, cb?: () => void, ...rest: unknown[]) => void;
  };
  const send = raw._sendPacket.bind(client);
  raw._sendPacket = (packet, cb, ...rest) => {
    const id = packet.cmd === 'puback' ? packet.messageId : undefined;
    const done = id === undefined ? undefined : pending.get(id);
    if (!done) return send(packet, cb, ...rest);
    pending.delete(id!);
    cb?.(); // let mqtt.js read the next message now
    done.then(
      () => send(packet),
      () => {}, // not handled: no ack, so the broker redelivers after a reconnect
    );
  };
}
```

A failed send drops the MQTT connection, and the bridge's persistent session (its client id is the pod's stable StatefulSet name) gets the unacknowledged telegrams again. The cost is the broker's in-flight window: only so many unacknowledged messages per client. Section 7.3 shows what that does to latency.

### 3.2 Kafka to MongoDB: committing only what's finished

Kafka has no per-message acknowledgement. A consumer commits an offset per partition, meaning "everything before this is done". Telegrams finish out of order: an invalid one at once, a stored one when its batch is written. Committing the newest offset would mark unstored telegrams as done. The client I chose (`@platformatic/kafka`, pure TypeScript, so no native addon on Bun or Alpine arm64) has `process()`, which commits each partition only up to the last offset below which every handler has finished. `ConsumeLoop` wraps it with a restart:

```ts
// src/common/kafka.ts (lines 94–118)
private async run() {
  while (!this.stopping) {
    try {
      this.stream = await this.consumer.consume({
        topics: this.topics,
        autocommit: false, // process() commits
        mode: MessagesStreamModes.COMMITTED,
        // A new group starts at the oldest message the topic still has.
        fallbackMode: MessagesStreamFallbackModes.EARLIEST,
        maxWaitTime: 500,
      });
      // … log line
      await this.stream.process(this.handler, this.options);
    } catch (err) {
      if (this.stopping) break;
      this.log.error(
        `${errorDetail(err)}; consuming again in ${this.retryMs} ms`,
      );
      await this.stream?.close().catch(() => {});
      await new Promise((r) => setTimeout(r, this.retryMs));
    }
  }
}
```

The handler resolves when the telegram's batch is done, and the batch is done only after both writes:

```ts
// src/ingest/telegram-processor.ts (lines 160–172)
try {
  const stored = await this.writer.insertBatch(batch);
  const duplicates = batch.length - stored.length;
  if (this.config.updateLastSeen)
    await this.devices.recordLastSeen(newestPerDevice(batch));
  // INGEST_SOURCE=kafka: to sensorgrid.readings too, before the batch is done
  // (readings-publisher.ts explains why the whole batch).
  await this.publisher.publish(batch, rooms);
  this.stats.stored += batch.length - duplicates;
  this.stats.duplicate += duplicates;
  this.stats.flushes++;
  this.stats.lastFlushAt = Date.now();
  done.resolve();
```

A failed batch rejects its handlers, `process()` stops and waits for the ones running, and the loop consumes again from the committed offsets: the batch comes again. Telegrams that were stored but not yet committed come back as duplicates, and `INGEST_DEDUPE=key` (a unique key per device, time slot and payload, in a collection beside the time series, which can't have a unique index) drops them.

**What this does not cover.** There is no dead-letter topic. A batch that can never be stored (MongoDB down for hours) is retried every 2 s, and the partition waits; with Kafka's 7-day retention nothing is lost, but nothing moves either. The RabbitMQ path dead-letters after 5 deliveries instead. And the dedupe key is claimed before the insert, not atomically with it, so a crash between the two loses that reading on redelivery: an existing, documented gap of the lab, not new here.

### 3.3 Readings to Flink, results to the API: at least once, made idempotent

The readings topic is at least once: a redelivered batch is published again. Publishing only what MongoDB newly stored wouldn't fix that, it would lose readings whose first publish failed (their dedupe keys are taken by then). So every reading carries MongoDB's dedupe key as `id`, and the Flink job keeps the first per id, in keyed state that expires after an hour:

```java
// flink/src/main/java/lab/sensorgrid/flink/SensorgridJob.java (lines 55–66)
WatermarkStrategy<Reading> watermarks =
    WatermarkStrategy.<Reading>forBoundedOutOfOrderness(cfg.outOfOrderness())
        .withTimestampAssigner((r, kafkaTs) -> r.ts)
        .withIdleness(cfg.idleness());

DataStream<Reading> readings =
    env.fromSource(source, watermarks, "readings")
        .uid("readings-source")
        .keyBy(r -> r.id)
        .filter(new DropRepeats(cfg.dedupeTtl()))
        .uid("drop-repeats")
        .name("drop repeats");
```

Flink's state is exactly once (checkpoints every 30 s), but its Kafka sinks are at least once: after a failure the job replays from the last checkpoint and may write a result again. Every result has an id (room and window start; device and the time the door opened), and the app upserts by it, so a repeat changes nothing:

```ts
// src/analytics/analytics.service.ts (lines 45–60)
async saveAlert(e: AlertEvent) {
  const base = {
    tenantId: new Types.ObjectId(e.tenantId),
    deviceId: e.deviceId,
    room: e.room,
    kind: 'door-open-too-long',
    openedAt: new Date(e.openedAt),
  };
  await this.alerts.updateOne(
    { _id: e.id },
    e.type === 'door-open'
      ? { $set: { ...base, raisedAt: new Date(e.at) } }
      : { $set: { closedAt: new Date(e.at) }, $setOnInsert: base },
    { upsert: true },
  );
}
```

Exactly-once sinks would need Kafka transactions and `read_committed` consumers, with every result held back until the next checkpoint (up to 30 s here). Idempotent writes give the same end state without that delay.

## 4. The Flink job

**Event time.** A reading's time is the gateway's receive timestamp, and watermarks are made per Kafka partition inside the source: 30 s of disorder allowed, and a partition quiet for a minute stops holding the watermark back. The point: replaying last week's readings produces last week's windows and alerts, at the right times, and a late or reordered reading doesn't fake an alert. The cost showed up in testing: when the simulator stopped, the last minute or two of windows didn't appear. Nothing was lost; a window only closes when a later reading moves the watermark past its end. A deployment with quiet periods needs a heartbeat or a processing-time fallback for that.

**Room statistics.** Readings with a room (the device's location), keyed by tenant and room, in tumbling windows (5 minutes by default, 1 minute in the demos). An `AggregateFunction` folds each reading into running sums as it arrives, so a window holds one small accumulator, not its readings: average, minimum and maximum of each number, share of true for each yes/no field, readings and distinct devices. Readings that arrive after their window closed are counted in a metric, not added.

**Doors left open.** Per contact sensor, a `KeyedProcessFunction` remembers the reading that opened the door and sets an event-time timer at opened + threshold:

```java
// flink/src/main/java/lab/sensorgrid/flink/DoorOpenAlert.java (lines 43–68)
public void processElement(Reading r, Context ctx, Collector<AlertEvent> out) throws Exception {
  Boolean closed = r.flags.get("closed");
  if (closed == null) return;
  Reading o = opening.value();
  if (!closed) {
    if (o == null) {
      opening.update(r);
      ctx.timerService().registerEventTimeTimer(r.ts + thresholdMs);
    }
    return;
  }
  // Closed. A reading older than the opening is out of order: it says nothing now.
  if (o == null || r.ts < o.ts) return;
  if (raised.value() != null) out.collect(AlertEvent.of("door-closed", o, r.ts));
  ctx.timerService().deleteEventTimeTimer(o.ts + thresholdMs);
  opening.clear();
  raised.clear();
}

@Override
public void onTimer(long ts, OnTimerContext ctx, Collector<AlertEvent> out) throws Exception {
  Reading o = opening.value();
  if (o == null || o.ts + thresholdMs != ts || raised.value() != null) return;
  raised.update(true);
  out.collect(AlertEvent.of("door-open", o, ts));
}
```

Operator ids are fixed (`uid(...)`), so a savepoint still restores after the job changes.

## 5. On Kubernetes

The Kafka path has its own namespace on the home lab's single-node k3s (`k8s/overlays/kafka`, deployed with `skaffold run -p kafka`): one KRaft Kafka node, Mosquitto, two bridges, the app, MongoDB, and Flink in application mode.

- **Flink with Kubernetes HA.** The JobManager keeps its leadership and a pointer to the latest checkpoint in ConfigMaps, so a new JobManager resumes the job from that checkpoint, under the same job id, instead of starting it over. That needs a service account whose role can only manage ConfigMaps in its namespace, and egress to the API server: the Flink pods are the only ones in the cluster that mount a token.
- **Pod Security "restricted" and default-deny networking**, like the other namespaces. Each image runs as its own fixed non-root user (Kafka 1000, Mosquitto 1883, Flink 9999). Network policies allow only the connections the diagram has: Kafka's port only from ingest, the bridges, Flink and the topics job; the bridges only to Mosquitto and Kafka.
- **Stable identities where they matter.** Kafka is a StatefulSet with a fixed cluster id, so its volume matches after a restart. The bridges are a StatefulSet too, because each pod's name is its MQTT client id: a restarted bridge resumes its own session.

## 6. Correctness under failure

The check I trust most compares two independent computations. For every 1-minute window Flink emitted, I counted the readings MongoDB holds for that room and minute, with a query, and compared it with Flink's count. They're computed separately (one by the ingest's batch writes and dedupe key, one by the job's deduplication and windows), so a lost or doubled reading anywhere shows up as a difference.

| Run   | What was broken during it                                                                  | Stored = simulator's distinct count | Windows compared | Differing |
| ----- | ------------------------------------------------------------------------------------------ | ----------------------------------- | ---------------- | --------- |
| Local | nothing                                                                                    | 1,979 of 1,979                      | 9                | 0         |
| Local | `kill -9` of the ingest, then the Flink TaskManager killed                                 | 12,869 of 12,869 (cumulative)       | 30               | 0         |
| k3s   | JobManager, ingest pod and a bridge pod force-deleted one after another, at 50 telegrams/s | 9,049 of 9,049                      | 12               | 0         |

After the JobManager was deleted, the job came back under the same id, restored from checkpoint 6. Later, scaling both Flink pods to zero and back (to quiet the machine for the benchmarks) restored it from checkpoint 117.

**What it proves:** for these runs, no reading was lost or counted twice between the gateway and MongoDB, or between MongoDB and Flink's windows, through those failures.

**What it does not prove:** that this holds for every interleaving. The failures were injected by hand at a few points, not systematically. It says nothing about Kafka itself failing: there's one broker, so there's no replica failover to test.

One thing the crash test found: after a `kill -9`, the new ingest instance waited about a minute before it got any partitions. The dead member keeps them until its session expires, and the client's default session timeout is 60 s. With 10 s it resumed after 11 s.

## 7. Benchmarks

### 7.1 Draining a backlog

**Method.** With the ingest stopped, 200,000 telegrams from 1,000 devices (one per device per minute of simulated time, from the published benchmark's generator in `bench/lib.ts`) are queued, either in Mosquitto for the ingest's persistent session or in a fresh Kafka topic with 6 partitions. Then the ingest starts (`node dist/main.js`, the build the published numbers used), and the timer runs from the first telegram received to the last batch written, across all ingest processes. Every run checks that exactly 200,000 telegrams arrived and 200,000 readings are in MongoDB. Three runs per cell (two for the last rows). Machine: an Apple M6 Mac (12 cores, 16 GB) in my home lab; MongoDB 8.3.18, Mosquitto 2.1.4 and Kafka 4.2.2 in Docker on a VM with 8 CPUs and 10 GiB; the app on the host, Node 26.15.1.

| Setup (1,000 devices unless noted)                        | Telegrams/s                 | Readings per MongoDB commit | Ingest CPU (cores) |
| --------------------------------------------------------- | --------------------------- | --------------------------: | -----------------: |
| MQTT (Mosquitto), as the published drain                  | 77,730 / 83,056 / 83,717    |                        8–10 |          0.82–0.84 |
| Kafka, up to 10 batches in flight (the default now)       | 103,146 / 106,213 / 111,794 |                           9 |          0.78–0.82 |
| Kafka, 10 batches, also publishing the readings for Flink | 78,895 / 84,104 / 93,765    |                           9 |          0.74–0.80 |
| Kafka, 2 batches in flight (my first default)             | 37,545 / 37,821 / 39,952    |                           2 |          0.66–0.67 |
| Kafka, 40 devices                                         | 175,747 / 176,211           |                          49 |          1.14–1.15 |
| MQTT, 40 devices                                          | 69,132 / 79,051             |                        8–10 |          0.75–0.77 |
| Kafka + publishing, 2 ingest processes                    | 79,745 / 114,220            |                           9 |     0.59–0.72 each |
| Kafka + publishing, 3 ingest processes                    | 111,359 / 123,077           |                          10 |     0.53–0.58 each |

What I took from it:

- **The in-flight limit decides the batch size, and the batch size decides MongoDB's cost.** While one batch is written, the next one fills, but only up to the number of telegrams allowed to wait. With 2 batches (1,000 telegrams) in flight, a batch held about 500 readings for 1,000 devices, and MongoDB committed 2 readings per device bucket: about 38,000/s, with the ingest idle a third of the time. With 10 batches, 9 per commit and about 106,000/s. The MQTT ingest acknowledges on receipt, so nothing limits its batches; that's why it beat my first Kafka default.
- **With few devices, Kafka's batched fetches show.** At 40 devices a batch groups 49 readings per bucket commit, and one process stores 176,000 telegrams/s, at 1.15 cores. The MQTT path stays around 70,000–80,000/s whatever the device count: there, one Node thread handles every MQTT packet and writes a PUBACK for each (the published CPU profile put 17 % of the ingest's time in writing PUBACKs). A Kafka consumer gets fetched record batches and commits one offset per partition.
- **Publishing the readings costs about a fifth** (medians 106,213 and 84,104/s), and it's worth it: it's what lets the stream processing reuse the ingest's decoding.
- **More consumers help less than linearly.** With 3 processes, about 117,000/s, and each process used only about 0.55 cores: the single MongoDB is the shared limit. Kafka spread the work evenly (one run split 66,200 / 64,600 / 69,200 telegrams). One 2-process run was slow (79,745/s), with one process at 0.08 cores, most likely because it joined the group late; I didn't investigate further.
- **Comparing with the published numbers.** The blog's MQTT drain was 24,600/s on a different machine (a Ryzen 5 PRO 4650U laptop); the same drain runs at about 83,000/s on this one. So these rows compare with each other, not with the published ones.

### 7.2 A bug the drain benchmark found

The first runs with publishing turned on never finished: after 200,000 telegrams the ingest had received 434,000 and stored 83,000. Every batch failed, was redelivered, and failed again. The client's error said only "Producing messages failed." After making the logs print what that error wraps (`src/common/errors.ts`), the broker's reason was there: "The request included a message larger than the max message size the server will accept."

A standalone test sending 4,500 readings in one request passed. Logging the failing batch inside the app showed why it differed: **4,490 readings from only 152 devices.** The consumer fetches large chunks one partition at a time, so a batch of thousands holds mostly one telegrams partition's devices (1,000 devices over 6 partitions is about 167 each). The readings topic is keyed by device too, with the same partition count, so all of those readings hashed to one readings partition: a 1.1 MB record batch, over Kafka's 1 MB `message.max.bytes`. Every redelivery rebuilt the same batch, a poison loop that larger batches made certain, but any deployment with big enough batches could hit.

The fix keeps the keying (it's what keeps each device in order) and bounds each request instead:

```ts
// src/ingest/readings-publisher.ts (lines 103–109)
// In chunks, one after another (so each device's readings stay in order). A batch
// can come almost entirely from one telegrams partition, a few hundred devices; keyed
// the same way, all of its readings then land on one readings partition, and Kafka
// refuses a record batch over 1 MB (message.max.bytes). Found by the drain benchmark:
// 4,490 readings from 152 devices, 1.1 MB, refused on every redelivery.
for (const chunk of chunks(messages, CHUNK_BYTES))
  await this.producer.send({ messages: chunk });
```

The lesson I keep: co-partitioned topics (same key, same partition count) carry the skew of one into the other. That's usually what you want for joins, and here it turned an average-sized batch into an oversized record batch.

### 7.3 End-to-end latency

**Method.** The whole path live: one process publishes telegrams over MQTT at a steady rate for 30 s (20 s at 10,000/s), spread over 1,000 devices; the bridge forwards them; the ingest stores and publishes them. A telegram's latency is the readings record's timestamp (set when the ingest publishes it, after the MongoDB write) minus the time it was published over MQTT. Every run saw every telegram.

|     Rate | Ingest flush | Broker in-flight limit per client |      p50 |      p90 |      p99 |      max |
| -------: | -----------: | --------------------------------- | -------: | -------: | -------: | -------: |
|    200/s |          1 s | 20 (compose)                      |   555 ms |   955 ms | 1,048 ms | 1,097 ms |
|    200/s |       100 ms | 20                                |    79 ms |   120 ms |   135 ms |   202 ms |
|  1,000/s |          1 s | 20                                |   323 ms |   523 ms |   587 ms |   740 ms |
|  1,000/s |       100 ms | 20                                |    84 ms |   127 ms |   159 ms |   279 ms |
|  3,000/s |          1 s | 20                                | 1,291 ms | 2,052 ms | 2,210 ms | 2,280 ms |
|  3,000/s |       100 ms | 20                                | 1,350 ms | 2,996 ms | 3,525 ms | 3,614 ms |
|  3,000/s |          1 s | 1,000 (k8s config)                |   143 ms |   212 ms |   252 ms | 1,059 ms |
|  3,000/s |       100 ms | 1,000                             |    98 ms |   140 ms |   154 ms |   260 ms |
| 10,000/s |       100 ms | 1,000                             |    66 ms |    96 ms |   221 ms |   302 ms |

What I took from it:

- **At low rates, latency is the flush window.** At 200/s a 500-reading batch never fills, so readings wait for the 1 s timer: p50 555 ms. At 1,000/s the batch fills in half a second, and p50 drops to 323 ms. A 100 ms flush gives about 80 ms at both rates, at the cost of smaller batches (more MongoDB work per reading, measured in the published live-traffic benchmark).
- **At 3,000/s the bridge was the bottleneck, and the flush didn't matter.** The bridge holds each MQTT acknowledgement until Kafka has the telegram, and the compose Mosquitto allows 20 unacknowledged messages per client (kept that way because the published benchmarks used it). Twenty per Kafka round trip couldn't keep up, so a queue built in the broker: median 1.3 s whichever flush. On a second Mosquitto with the Kubernetes overlay's limit of 1,000, the same load took 98–143 ms at the median.
- **One bridge carried 10,000 telegrams/s** with a 66 ms median and 221 ms p99. I didn't push it further.

### 7.4 Mistakes in my own measurements

- **Comparing across machines.** My first summary said one process drained Kafka "6 times faster than MQTT": 156,000/s against the published 24,600/s. The 24,600 came from another machine, and my run used 40 devices instead of 1,000. Measured side by side here, with the same data, it's 106,000 against 83,000 (medians, 1,000 devices). The script now runs both drains, so the comparison is always made on one machine.
- **A leaked session wrecked a run.** Each MQTT drain made a persistent session under a new client id and never removed it, so the broker queued every later telegram for every old session. After a dozen runs Mosquitto held 3.2 GB, the VM swapped, and one run stalled with 200,000 received and 510 stored. The script now removes its session after each run. Those runs are not in the results.
- **A shell variable leaked between runs.** `KAFKA_IN_FLIGHT=1000 b drain ...`, where `b` is a shell function, keeps the assignment in `sh` after the call. Every Kafka run after the first "2 batches" cell silently ran with the old limit. I noticed because the results recorded the setting (`"inFlight":"1000"` everywhere), and reran them all with `env`.
- **A busy machine.** The k3s cluster in the same VM was using 2.5 to 4.4 cores during the first attempt. I scaled the Kafka namespace's Flink, Kafka and bridge pods to zero for the runs in the tables, and restored them afterwards.

## 8. How I test it

- **Unit tests** (`bun test`): result parsing (well-formed results accepted, anything else skipped instead of retried forever), the partition key, the dedupe key shared with MongoDB, the request splitting, and the Kafka config's validation.
- **Kafka e2e** (`bun run test:e2e:kafka`, also in CI against a broker service container): the app with `INGEST_SOURCE=kafka` and per-run topics. Two gateways' copies of one telegram and a garbage message go in; one reading is stored, both copies are published with the same id, the garbage is counted as invalid. Then results go in (a repeat, a malformed one, an alert that opens and closes) and come out of the API, with tenant isolation checked.
- **The Flink job** (`mvn verify`, also in CI): parsing, the aggregate, and the two stateful functions in Flink's operator test harness, with real keyed state, watermarks and timers:

```java
// flink/src/test/java/lab/sensorgrid/flink/DoorOpenAlertTest.java (lines 44–57)
void raisesWhenTheWatermarkPassesTheThreshold() throws Exception {
  read(door("D1", 0, false));
  read(door("D1", 5 * MIN, false)); // still open: no second timer
  h.processWatermark(10 * MIN - 1);
  assertThat(out()).isEmpty();

  h.processWatermark(10 * MIN);
  assertThat(out()).hasSize(1);
  AlertEvent e = out().get(0);
  assertThat(e.type).isEqualTo("door-open");
  assertThat(e.id).isEqualTo("D1|0");
  assertThat(e.openedAt).isZero();
  assertThat(e.at).isEqualTo(10 * MIN);
}
```

The other cases: a door that closes after the alert produces "door-closed" with the same id; a short opening raises nothing and the next opening starts its own clock; a "closed" reading older than the opening is ignored; devices don't affect each other.

**What the tests don't cover:** the bridge (no MQTT broker in CI; it was checked by hand, locally and on k3s), the Kubernetes HA restore (checked by hand, section 6), and throughput (section 7 is a script, not a test).

## 9. Problems found along the way

| Problem                                 | How it showed                                                                       | Fix                                                                             |
| --------------------------------------- | ----------------------------------------------------------------------------------- | ------------------------------------------------------------------------------- |
| Ingest stalled a minute after a crash   | New instance consumed nothing for ~60 s after `kill -9`                             | Session timeout 10 s (client default 60 s); resumed after 11 s                  |
| Publish loop on large batches           | 434,000 received, 83,000 stored; "Producing messages failed."                       | Requests of at most 512 KB; the log now shows the broker's reason (section 7.2) |
| Batches too small                       | Kafka drain at ~38,000/s, MongoDB 2 readings per commit                             | 10 batches in flight by default (section 7.1)                                   |
| Flink HA looked in the wrong namespace  | JobManager crash loop: its ConfigMap request went to namespace `default` and failed | `kubernetes.namespace` in the Flink config; an environment variable isn't read  |
| Flink started before its topics existed | First start failed with "unknown topic", then recovered                             | The JobManager waits for the topics job to finish (compose)                     |
| JUnit versions mixed                    | Flink tests failed: JUnit 6 beside the 5.11 that `flink-test-utils` brings          | Pinned to 5.11; Dependabot told to leave JUnit and Flink alone                  |
| Dependabot bumped Flink alone           | PR moved `flink.version` to 2.4 with the connector built for 2.3 and a 2.3 image    | Closed; Flink, connector and image are upgraded together by hand                |

## 10. Working with an AI coding agent

I built this with an AI coding agent (Claude Code) in one working session: I set the direction (Flink rather than Kafka Streams; Compose and a dev namespace rather than production), and the agent wrote most of the code, the manifests and the tests. What made it work is the same rule I apply to my own changes: a change is accepted on a measurement or a test, not on its description. Most of the table in section 9 came out of that rule. The agent's first summary of the benchmark (the "6 times faster" comparison) was wrong, and rerunning it properly found two real problems in the code (sections 7.1 and 7.2) and three in the measurement itself (section 7.4).

## 11. What I would do differently, and known limits

- **Benchmark before choosing defaults.** The in-flight limit was a guess copied from the RabbitMQ path's prefetch (2 batches). The measurement showed it starved the batches. `AMQP_PREFETCH` had the same default and, measured afterwards, the same problem: about 16,000 telegrams/s with it, 35,000 to 60,000 with 5 to 20 batches (README, "RabbitMQ ingest"). Its default is now 10 batches.
- **A dead-letter topic.** A batch that can't be stored blocks its partition until it can. For MongoDB outages that's right (nothing is lost, it catches up); for a message that breaks the writer it isn't. A retry count per batch and a dead-letter topic would bound it.
- **A schema registry.** The JSON shapes were kept in step by hand between TypeScript and Java, and the e2e test checked one side. Since 23 December the readings and results have Avro schemas (`schemas/`) shared by both sides, and on k3s they go through a registry (Karapace) that refuses an incompatible version at the producer's first send; compose and the benchmarks still use JSON (README "Schemas and the registry").
- **Scope limits.** Three Kafka brokers with `min.insync.replicas=2` since 23 December, but all on one node (it was one broker, replication factor 1, for everything in sections 1–11), no auth or TLS on Kafka or Mosquitto until 23 December (on k3s they now have both; compose stays plain), one TaskManager, a single-node object store for the checkpoints (section 12), alerts that go to one Telegram chat with no escalation. The benchmarks ran on one machine with everything on it, MongoDB a single node.

## 12. Afterwards: the checkpoint that wasn't there

Two days after this was written, the Flink job had been down for about 21 hours without anyone noticing. The node (k3s in a VM on my Mac) had stopped while checkpoint 1700 was being written. The checkpoint's own files were complete, but the small HA file the JobManager's ConfigMap pointed at was empty: 0 bytes, most likely created but not yet synced to disk. Every JobManager start read it, failed with an `EOFException`, and exited, 248 times. Nothing was lost, because no telegrams arrived in that time and checkpoint 1700 itself was intact, so the job could be restored from it by hand (README, "When the JobManager won't start"). Getting there took three tries: the JobManager recovers the job graph it saved in its HA ConfigMap and ignores any restore setting until that ConfigMap is gone, and `standalone-job --fromSavepoint` wasn't picked up at all; the `execution.state-recovery.path` configuration key was.

Section 6 checked a JobManager that was deleted, not one whose node lost power mid-write. Two changes came out of it:

- **Checkpoints and HA files on an object store.** Garage, an S3-compatible store, runs in the namespace with `metadata_fsync` and `data_fsync` on. An S3 PUT stores the whole object or nothing, and Garage syncs it before answering, so there's no half-written file for a pointer to lead to. Flink tolerates 3 failed checkpoints in a row, so the store being away briefly doesn't restart the job.
- **Alerts.** Prometheus scrapes Flink's own metrics and Kafka consumer lag (kafka-exporter) and evaluates five rules: the job not running, no checkpoint in 5 minutes, restarts, growing lag, a target down. Alertmanager sends them, and their resolution, to a Telegram chat.

A kill test now covers the first (`scripts/flink-chaos.ts`): a checkpoint is triggered, and 0 to 150 ms later the JobManager, the TaskManager, both, Garage, or the JobManager with Garage is force-deleted. In 10 rounds the job always came back under the same id from a checkpoint at least as new as the last completed one, and checkpointed again 12 to 34 s after the kill. Stopping the JobManager fired the not-running alert after 142 s. What it doesn't test is the original failure, a power cut: that's covered by the store's sync settings, not by a test.
