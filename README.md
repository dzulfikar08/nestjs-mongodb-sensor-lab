# NestJS + MongoDB sensor lab

A small multi-tenant IoT sensor platform, built to learn **NestJS** and **MongoDB** and to measure where they hold up for sensor data and where they don't: MQTT, RabbitMQ or Kafka ingest, Flink stream processing, a MongoDB time-series collection, a tenant-scoped REST API, benchmarks, and a GitOps deploy to Kubernetes.

The app itself is called **sensorgrid**: that's the name of its database, queues, Kubernetes namespaces and deployments below.

Battery-free radio sensors (temperature, CO2 and humidity, occupancy, door contacts) send short telegrams. Gateways hear them and publish them over MQTT. sensorgrid decodes each telegram by its equipment profile, stores the readings in a MongoDB time-series collection, and serves them through a tenant-scoped REST API with OpenAPI docs.

It's a personal learning lab, not production code, and not based on any vendor's product.

## Write-ups

The lab is written up on my blog as the [Sensor lab series](https://dzulfikar.com/articles/series/sensor-lab/):

1. [NestJS and MongoDB for sensor data, measured](https://dzulfikar.com/articles/sensor-lab-nestjs-mongodb/): backlog drain, time-series write cost by device count, live-traffic cost per batch window, storage and queries against ClickHouse ([`bench/`](bench/README.md)).
2. [Every reading, 1.8 times](https://dzulfikar.com/articles/sensor-lab-duplicates/): crashes with MQTT acknowledged on receipt or after the write, the broker's in-flight window, and deduplicating copies from overlapping gateways.
3. [Three front doors: MQTT, RabbitMQ and Kafka](https://dzulfikar.com/articles/sensor-lab-three-front-doors/): the same NestJS ingest fed from each broker, and the one setting that decided most of the results.
4. [Kafka into Flink, without losing a reading](https://dzulfikar.com/articles/sensor-lab-kafka-flink/): the acknowledgement chain, the Flink job on event time, and a crash test that checks Flink's counts against MongoDB's.
5. [The checkpoint that wasn't there](https://dzulfikar.com/articles/sensor-lab-checkpoint-that-wasnt-there/): a node restart mid-checkpoint left Flink's HA pointer empty; moving checkpoints and HA to S3 (Garage), alerts, and a kill test.

The Kafka and Flink path also has a longer technical write-up in the repository: [docs/kafka-flink-writeup.md](docs/kafka-flink-writeup.md) (the design, the acknowledgement chain, the Flink job, correctness under failure, benchmarks, and the mistakes made along the way).

Some numbers from them, all on one machine in my home lab:

|                                                 |                                                                        |
| ----------------------------------------------- | ---------------------------------------------------------------------- |
| Backlog drain, one NestJS process               | about 24,600 telegrams/s, limited by Node's one thread                 |
| Time-series inserts, 1 writer, batches of 1,000 | 87,479/s from 10 devices, 6,718/s from 1,000 devices                   |
| MongoDB CPU per million readings, live          | 220 CPU-s writing every second, 35 writing every 60 s sorted by device |
| A month of 1,000 sensors                        | 18.9 MB in the time series, 213 MB in a plain collection               |
| Duplicates from overlapping gateways            | 80 extra per 100 readings without dedupe, 0 to 35 with it              |

## How it fits together

```
sensor ──radio──▶ gateway ──MQTT gateways/<gw>/telegrams──▶ MqttListener
                                                         │
                     TelegramProcessor (parse, look up the device, decode by profile, batch)
                                                         │
                                                  ReadingsWriter
                         ┌───────────────────────────────┴───────────────┐
                 readings (time-series collection)            devices.lastValues (current state)
                                                         │
               REST API (x-api-key → tenant) ── ReadingsService, DevicesService
```

```
src/
  config/      typed, validated settings (app.config.ts, ingest.config.ts)
  common/      guards: API key → tenant, admin token
  tenants/     tenants and their API keys (stored hashed)
  devices/     commissioning, device list, "last seen" state, discovered radios, change events to every pod
  readings/    time-series schema, ReadingsService (API reads), ReadingsWriter (ingest writes), hourly rollup
  ingest/      MQTT listener, AMQP and Kafka consumers, telegram parser, batching processor, readings publisher, ingest stats
  webhooks/    tenants' threshold webhooks: rules, the crossing check, signed delivery with retries
  analytics/   the Flink job's results: room stats and alerts, their consumer and API
  bridge/      the MQTT-to-Kafka bridge (its own entry point, src/bridge.ts)
  broker-metrics/  Mosquitto's $SYS counters for Prometheus (its own entry point, src/broker-metrics.ts)
  shake/       the shake game's rules and page (its own entry point, src/shake.ts)
  profiles/    decoders for five equipment profiles, with tests
  health/      /health (liveness) and /ready (MongoDB reachable)
bench/         the benchmarks, their results and notes
scripts/       demo seed, gateway simulator, the sharding and load labs
flink/         the Flink job (Java, Maven): room stats and door alerts from the readings topic
infra/         Mosquitto, RabbitMQ and Kafka config, a sharded MongoDB cluster for the lab
k8s/           Kubernetes: kustomize base, dev and kafka (Skaffold) and prod (Argo CD) overlays
skaffold.yaml  the dev loop on Kiri's k3s
```

## Run it

Needs Bun 1.5 or newer (`curl -fsSL https://bun.sh/install | bash`) and Docker. The benchmarks also need Node 24+ (see below).

```bash
bun install
cp .env.example .env            # ADMIN_TOKEN is used to create tenants
bun run infra:up                # MongoDB on :27018, Mosquitto on :1884
bun run start:dev               # API on :3000, OpenAPI UI on /docs
bun run demo:seed               # in another shell: one tenant, 40 sensors -> .demo.json
bun run demo:sim 50             # simulated gateways, 50 telegrams/s (Ctrl-C to stop)
```

Then:

```bash
KEY=$(bun -p 'require("./.demo.json").apiKey')
DEV=$(bun -p 'require("./.demo.json").devices[0].eurid')   # an air-quality sensor
curl -H "x-api-key: $KEY" localhost:3000/devices
curl -H "x-api-key: $KEY" "localhost:3000/devices/$DEV/readings?limit=5"
curl -H "x-api-key: $KEY" "localhost:3000/devices/$DEV/readings/series?field=co2Ppm&bucket=1m"
curl -H "x-admin-token: change-me" localhost:3000/ingest/stats
curl -H "x-admin-token: change-me" localhost:3000/ingest/discovered   # radios nobody has commissioned
curl -H "x-api-key: $KEY" -H 'content-type: application/json' localhost:3000/webhooks \
  -d '{"url": "https://example.com/hook", "field": "co2Ppm", "op": ">", "threshold": 1000}'   # see "Webhooks"
```

Or open http://localhost:3000/docs, click Authorize and paste the key.

Deleting a device is a soft delete. It disappears from the API, its readings stay until their 30-day TTL, and the radio ID can be commissioned again by any tenant. Ingest stops accepting it as soon as the delete returns ("Device changes reach every pod"):

```bash
curl -X DELETE -H "x-api-key: $KEY" localhost:3000/devices/$DEV
curl -H "x-api-key: $KEY" localhost:3000/devices/deleted                 # newest first
curl -X POST -H "x-api-key: $KEY" localhost:3000/devices/$DEV/restore   # 409 if commissioned again since
```

Device lists are paged: `GET /devices?limit=100&offset=0` (limit 1 to 1000, sorted by name, then radio ID). A leaked tenant key is replaced with `POST /tenants/<id>/api-key` (admin token); the old key stops working at once.

| Command                  |                                                                                                                                                                                                       |
| ------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `bun test`               | unit tests: profile decoders, telegram parser, config parsing                                                                                                                                         |
| `bun run test:e2e`       | the HTTP API against the Docker MongoDB (database `sensorgrid_test`): tenant isolation, validation, error shapes against the OpenAPI docs, key rotation, paging, security headers, rate limit, health |
| `bun run test:e2e:kafka` | the Kafka path against a real broker (`E2E_KAFKA_BROKERS=127.0.0.1:9095`, topics per run): telegrams stored and published, stream results stored and served                                           |
| `mvn verify` in `flink/` | the Flink job's tests and jar (or `docker build -f flink/Dockerfile .`)                                                                                                                               |
| `bun lint`               | type-aware lint; rules in `bunfig.toml`                                                                                                                                                               |
| `bun check`              | type check                                                                                                                                                                                            |
| `bun fmt`                | format (`bun fmt --check` in CI)                                                                                                                                                                      |
| `bun audit --prod`       | known vulnerabilities in runtime dependencies                                                                                                                                                         |
| `bun run verify`         | lint, type check, format check, unit tests and build in one go                                                                                                                                        |

GitHub Actions runs the same on every push and PR (`.github/workflows/ci.yml`): lint, type check, format check, unit tests, build, both e2e suites against MongoDB and Kafka service containers, the Flink job's tests, `bun audit` on runtime dependencies, and a gitleaks secret scan over the whole history. Another job builds the Docker image, checks that it starts against MongoDB, scans it for vulnerabilities with Grype, and validates the rendered `k8s/` overlays and Argo CD apps with kubeconform. On `main`, once all of them pass, the release job publishes a signed multi-arch image to GHCR and a deploy commit on the `deploy` branch, which Argo CD tracks (see "Production").

`bench/` is left out of lint and formatting: it's the code behind the published numbers and stays as it was measured. The app under test in the benchmarks runs on **Node** (`node dist/main.js`, built by `bun run build` as a Node-compatible bundle), so the results stay comparable with the published ones. The numbers were measured with the Nest CLI build; they have not been re-run on the Bun-built bundle. The benchmarks read CPU from `/proc` and the Docker cgroup, so they run on Linux only.

## Configuration

Read once at startup and validated: a bad value stops the app with a message instead of being misread. See `src/config/`.

| Variable                                          | Default                                       |                                                                                          |
| ------------------------------------------------- | --------------------------------------------- | ---------------------------------------------------------------------------------------- |
| `PORT`                                            | `3000`                                        |                                                                                          |
| `MONGODB_URI`                                     | required                                      |                                                                                          |
| `ADMIN_TOKEN`                                     | required                                      | for `/tenants` and `/ingest/*`; 32+ characters when `NODE_ENV=production`                |
| `RATE_LIMIT_PER_MIN`                              | `0` (off)                                     | requests per minute per client IP and pod; k8s sets 600                                  |
| `TRUST_PROXY_HOPS`                                | `0`                                           | proxies in front, so the client IP comes from `X-Forwarded-For`                          |
| `BODY_LIMIT`                                      | `16kb`                                        | largest JSON body                                                                        |
| `LOG_FORMAT`, `ACCESS_LOG`                        | `text`, `0`                                   | `json`: one JSON object per line; `1`: log every request with its request id             |
| `MQTT_URL`                                        | unset                                         | unset: API only, no ingest                                                               |
| `MQTT_CLIENT_ID`                                  | unset                                         | set: a persistent session, so the broker queues while the ingest is down                 |
| `MQTT_SHARE_GROUP`                                | unset                                         | set: instances in the group share the telegrams                                          |
| `INGEST_ACK`                                      | `receipt`                                     | `after-write` holds each MQTT ack until the reading is stored                            |
| `INGEST_BATCH`, `INGEST_FLUSH_MS`                 | `500`, `1000`                                 | write when the batch is full or this old                                                 |
| `INGEST_MAX_PENDING`                              | 100 × `INGEST_BATCH`                          | MQTT: stop reading from the broker while this many readings wait to be stored; `0`: off  |
| `INGEST_SORT`                                     | `1`                                           | sort each batch by device before the insert                                              |
| `INGEST_LAST_SEEN`                                | `1`                                           | keep each device's latest values on its document                                         |
| `INGEST_DISCOVERED`                               | `1`                                           | list radios no tenant has commissioned ("Discovered radios")                             |
| `INGEST_DEDUPE`, `INGEST_DEDUPE_MS`               | `none`                                        | `memory` (per instance, 2 s window) or `key` (unique key in MongoDB, 1 s slot)           |
| `INGEST_MODE`, `COMPACT_MS`                       | `direct`, `0`                                 | `landing`: write to a plain collection and compact into the time series                  |
| `INGEST_SOURCE`                                   | `mqtt`                                        | `amqp`: a RabbitMQ queue ("RabbitMQ ingest"); `kafka`: a Kafka topic ("Kafka and Flink") |
| `AMQP_URL`                                        | unset                                         | required with `amqp`                                                                     |
| `AMQP_QUEUE`, `AMQP_PREFETCH`                     | `sensorgrid.telegrams`, 10 × `INGEST_BATCH`   | the queue, and how many unacked telegrams a consumer holds                               |
| `KAFKA_BROKERS`                                   | unset                                         | comma-separated; required with `kafka` or `KAFKA_RESULTS=1`                              |
| `KAFKA_TELEGRAMS_TOPIC`, `KAFKA_READINGS_TOPIC`   | `sensorgrid.telegrams`, `sensorgrid.readings` | readings are published for Flink; an empty value turns that off                          |
| `KAFKA_ROOM_STATS_TOPIC`, `KAFKA_ALERTS_TOPIC`    | `sensorgrid.room-stats`, `sensorgrid.alerts`  | the Flink job's results                                                                  |
| `KAFKA_INGEST_GROUP`, `KAFKA_RESULTS_GROUP`       | `sensorgrid-ingest`, `sensorgrid-results`     | consumer groups                                                                          |
| `KAFKA_IN_FLIGHT`                                 | 10 × `INGEST_BATCH`                           | telegrams waiting for their batch per instance; also caps the batch size                 |
| `KAFKA_RESULTS`                                   | `0`                                           | `1`: store the Flink job's room stats and alerts in MongoDB                              |
| `KAFKA_CLIENT_ID`                                 | `sensorgrid`                                  | prefix of the Kafka client ids                                                           |
| `ROLLUP_MS`, `ROLLUP_LATE_HOURS`                  | `0` (off), `3`                                | roll readings up by hour every N ms, recomputing the last hours ("Hourly rollups")       |
| `WEBHOOKS_SEND`, `WEBHOOKS_POLL_MS`               | `1`, `5000`                                   | this process sends due webhooks, looking for retries this often ("Webhooks")             |
| `WEBHOOKS_RETRY_BASE_MS`, `WEBHOOKS_MAX_ATTEMPTS` | `10000`, `30`                                 | retry after base × 2^(n−1), at most an hour apart; then give up                          |
| `WEBHOOKS_TIMEOUT_MS`, `WEBHOOKS_REFRESH_MS`      | `10000`, `10000`                              | per attempt; how often each process rereads the webhooks                                 |
| `WEBHOOKS_ALLOW_HTTP`, `WEBHOOKS_ALLOW_PRIVATE`   | `0`, `0`                                      | development and tests: `http://` URLs, loopback and private addresses                    |

The bridge (`bun run start:bridge`) reads `MQTT_URL`, `KAFKA_BROKERS`, `PORT`, `LOG_FORMAT`, `MQTT_SHARE_GROUP` (default `kafka-bridge`) and `MQTT_CLIENT_ID` (default `kafka-bridge-<hostname>`; keep it stable, it names the persistent session). The Flink job reads `KAFKA_BROKERS`, the topic names, `ROOM_STATS_WINDOW_SECONDS` (300), `DOOR_OPEN_ALERT_SECONDS` (600), `OUT_OF_ORDERNESS_SECONDS` (30), `IDLENESS_SECONDS` (60) and `DEDUPE_TTL_SECONDS` (3600).

The non-default values exist so the benchmarks can compare them; `bench/README.md` has what each one costs.

## Discovered radios

Telegrams from a radio no tenant has commissioned used to be counted and dropped. Now the ingest also keeps one document per such EURID in `discovered_devices`: when it was first and last heard, how many telegrams, its telegram type, and the gateway and RSSI it was last heard with. `GET /ingest/discovered` lists them, most recently heard first, for whoever commissions devices.

- **The operator's list, not a tenant's.** The exercise asked for `GET /devices/discovered`, but a radio has no tenant until it's commissioned, and gateways don't belong to tenants here. A tenant's list would show every radio near anyone's gateway, the neighbours' included. So it sits behind the admin token. With gateways registered per tenant, it could become a tenant's list of what their own gateways hear.
- **One upsert per radio a second, not one per telegram.** The ingest counts sightings in memory and writes them every `INGEST_FLUSH_MS` with one `bulkWrite`: `$inc` the count, `$min` the first sighting, `$max` the last. `$min` rather than `$setOnInsert`, because several ingest pods write their counts in no particular order. The write isn't tied to the telegram's ack, since these are hints: a crash loses a second of counts.
- **Commissioned radios drop out when read.** The list joins `devices` (`$lookup` on the live-device index) and leaves out any EURID that is live. Commissioning evicts the radio from every ingest pod's device cache, so it stops being recorded at once. A device that's deleted and then heard again shows up again. Radios not heard for 7 days expire (TTL index). Sender ids that aren't 8 hex digits are not recorded.

## Device changes reach every pod

The ingest caches each device lookup for 30 s, so it doesn't query MongoDB per telegram. Before this, a deleted device kept being stored for up to 30 s, and a newly commissioned one kept being dropped as unknown for as long.

- **In the process: `@nestjs/event-emitter`.** Commissioning, deleting or restoring a device emits `device.changed` with its EURID, and `TelegramProcessor` drops that cache entry. A lookup that was in flight is dropped too, since it may have read the old state. That is all a single process (`bun run dev`, docker compose) needs.
- **Between pods: a capped collection.** On k8s the API pods change devices and the ingest pods hold the cache, and an in-process event never leaves its process. MongoDB runs standalone here, so there are no change streams, which need a replica set. Instead each change is also written to `device_changes`, a 1 MB capped collection, and every pod follows it with a tailable cursor (`awaitData`) and emits other pods' changes locally (`src/devices/device-events.ts`). Tailable cursors work on a standalone server. The service awaits the write, so by the time `DELETE` returns, the change is in the collection.
- **Measured:** two app instances on one database (the e2e test does the same). The ingest side evicted the device a median 0.3 ms after the `DELETE` returned, 1.7 ms at worst over 30 deletes, on one machine. On k3s, with the simulator sending a device's telegrams through Mosquitto, the bridge and Kafka, the last reading the ingest pod stored had a timestamp 1.1 s before the API pod recorded the delete. After the restore, the first one came 36 ms before the restore was recorded: it was still on its way through the bridge and Kafka.
- **When a change is missed.** If the write fails, other pods fall back to the 30 s expiry, which stays as the backstop. If a pod's cursor dies (MongoDB restarted, or the collection wrapped past it), the pod empties its whole device cache when it reconnects, because it can't know what it missed.
- **Why not Redis pub/sub or Kafka.** MongoDB is the one store every pod already talks to, and the network policies already allow it. A tenth of a millisecond doesn't need a broker.

## Webhooks

A tenant registers a URL and a rule, such as `co2Ppm > 1000`, for all its devices or one. When a device's readings cross it, the app POSTs `threshold.crossed`; when they drop back, `threshold.cleared`. Once per crossing, not with every reading above the threshold.

```bash
curl -H "x-api-key: $KEY" -H 'content-type: application/json' localhost:3000/webhooks \
  -d '{"url": "https://example.com/hook", "field": "co2Ppm", "op": ">", "threshold": 1000}'
# → {"id": "...", ..., "secret": "whsec_..."}   the secret is shown this once
curl -H "x-api-key: $KEY" localhost:3000/webhooks/<id>/deliveries      # every delivery, its attempts and last status
curl -X DELETE -H "x-api-key: $KEY" localhost:3000/webhooks/<id>
```

The body is `{"type": "threshold.crossed", "timestamp": ..., "data": {"webhookId", "deviceId", "field", "op", "threshold", "value", "at"}}`, where `at` is the reading's time.

- **Signed as Standard Webhooks.** Headers `webhook-id`, `webhook-timestamp`, and `webhook-signature: v1,<base64 HMAC-SHA256 of "id.timestamp.body">`, keyed with the webhook's secret. A receiver checks it with any Standard Webhooks library (or `@VerifyWebhook()` in Nest), rejects old timestamps, and skips an id it has already seen. A unit test checks the signature against `@nestjs/webhooks`'s own signer. The secret is stored as is, unlike API keys (hashed), because signing needs it.
- **A crossing is found once, by one pod.** After each stored batch, the ingest checks its readings against the tenants' rules, held in memory: with no webhooks there is no query at all. Each webhook keeps its last answer per device in `webhook_states`. A change of answer is one conditional upsert (other answer, older reading), so of two pods that see the same crossing, one wins and the other's insert hits the duplicate `_id`. A late reading older than the stored one can't flip it back. The e2e test runs the check ten times at once and gets one delivery.
- **Retries with backoff.** Each crossing becomes a document in `webhook_deliveries`, the queue and the log at once. A sender leases due ones with `findOneAndUpdate`, POSTs, and records the outcome only if it still holds the lease. A non-2xx answer or no answer is retried after 10 s, 20 s, 40 s and so on, at most an hour apart, with jitter, 30 attempts in all (about 20 hours), always with the same `webhook-id` and body. A crash mid-attempt leaves the lease to expire, and the delivery is sent again. Deliveries are independent, so a `cleared` can arrive before a `crossed` that is being retried (the e2e test sees it happen): a receiver orders them by `data.at`. The log is kept 7 days.
- **No requests into the network.** The tenant chooses the URL, so a URL that points at MongoDB, the cluster, or a cloud metadata address must not be called. The HTTP request is `@nestjs/webhooks`'s `HttpWebhookTransport`: https only, no credentials in the URL, every address the host resolves to checked (loopback, private, link-local and metadata refused), the socket pinned to the address that was checked (so DNS can't answer differently the second time), redirects not followed, and the answer cut at 4 KB. A refused address fails the delivery without retries. On k8s the network policy lets only the ingest pods out, and only to public addresses on port 443.
- **Why not all of `@nestjs/webhooks`.** It has endpoints, fan-out, retries, a delivery log and auto-disabling, but its stores are PostgreSQL and MySQL, and its messages travel through `@nestjs/outbox`, which needs transactions (a standalone `mongod` has none). A MongoDB store would be over 30 methods across the two packages. The queue here is three small collections, and the parts that are hard to get right (the address checks and signing) come from the package or are checked against it.
- **Limits.** 20 webhooks per tenant. A crossing in a batch whose check fails (MongoDB unreachable just after the insert) is not sent: the check runs after the batch is acknowledged, so it can never fail or redeliver stored readings. A new or deleted webhook takes effect on its own pod at once and on the others within `WEBHOOKS_REFRESH_MS` (10 s). Pending deliveries of a deleted webhook fail with "webhook deleted".

## Hourly rollups

`ReadingsRollup` fills `readings_hourly` with one row per device and hour, from the raw readings with `$merge`. Per field it stores the sum, min, max and count, not the average, so hours add up into days exactly.

- **When.** Every `ROLLUP_MS`, an interval registered with `@nestjs/schedule`'s `SchedulerRegistry`. Off by default, so the benchmarks run as they were measured; k8s sets 5 minutes on the API pods. The first run fills in everything the readings still hold (30 days), one day per aggregation. After that, each run recomputes from `ROLLUP_LATE_HOURS` (3) before its last end up to the last complete hour, and replaces those rows. Readings that arrive late, through a backlog, are picked up by the next run. Anything later than 3 hours reaches the raw readings but not the rollup.
- **One pod at a time.** A lease in the `rollups` collection: an upsert that only matches when nobody holds it or the lease has expired. The same document records how far the rollup has run. A second run alongside the first would only rewrite the same rows, so the lease saves work and correctness doesn't depend on it. That's also why it isn't `@nestjs/locks`, which ships no MongoDB store.
- **Where `series` uses it.** For ranges over 2 days in `1h` or `1d` buckets, once a run has finished. The whole hours the rollup covers come from `readings_hourly`. The partial hours at either end, and anything since the last run, come from the raw readings. The two are merged per bucket. The e2e test checks that a series reads the same before and after a rollup, edges included. Shorter ranges and minute buckets always read the raw readings. The API still caps a range at 31 days, though hourly rows are kept a year.
- **`explain()`, before and after.** 864,000 seeded readings (20 devices, one a minute for 30 days), and a 29-day series for one device:

  | `series`, 29 days, one device | MongoDB (`explain`, `executionStats`)                       | HTTP response |
  | ----------------------------- | ----------------------------------------------------------- | ------------- |
  | raw readings                  | 696 buckets fetched, 41,760 readings unpacked, 39 ms        | 28–37 ms      |
  | `readings_hourly`             | 696 rows fetched through `{tenantId, deviceId, hour}`, 1 ms | 6–11 ms       |

  Both returned the same 696 hourly and 29 daily points. The time series is already compact (one bucket per device and hour at this rate), so the saving is in unpacking and grouping 41,760 readings, not in reading them from disk. The first rollup of all 864,000 readings took under 2 seconds.

## Sharding `readings`

If `readings` outgrew one server, the shard key would be `{ "meta.tenantId": 1, "meta.deviceId": 1 }`. It is not `ts` alone, because that sends every new reading to one shard. Measured on a small cluster, not run in production: MongoDB here is one server.

- **What a time-series collection allows.** Only the `metaField`, its subfields and the `timeField`. The `timeField` must be last and ranged, and since MongoDB 8.0 a key containing it is deprecated ([limitations](https://www.mongodb.com/docs/manual/core/timeseries/timeseries-limitations/)). Zones aren't supported. MongoDB shards the buckets: `ts` becomes `control.min.ts`, `meta.deviceId` stays `meta.deviceId`.
- **Why not `ts`.** Time only grows, so every new reading sorts after all others and goes to the chunk that ends at `MaxKey`, on one shard. The balancer moves older ranges away, which spreads the storage but not the writes. Reading one device's latest values names no time range, so that query asks every shard.
- **Why tenant, then device.** Every API read of readings names both (`latest`, `series`), so each one goes to one shard. A tenant's devices sit next to each other, so a whole tenant (an export, a deletion, a dashboard over its devices) touches one or two shards. Writes still spread, because the devices themselves are spread over the chunks.
- **What it costs.** A new tenant's ObjectId sorts above every existing one, so a new tenant starts in the top chunk until the balancer splits it. A large tenant still spreads, since `deviceId` splits inside it. One device can't be split, but it never needs to be: the benchmarks stored 8.64 million readings in 18.9 MB (bench section 4), so even a device reporting every second stays far below a 128 MB chunk for its 30 days. That is also why `ts` isn't added as a last field.
- **The other candidate: `{ "meta.deviceId": "hashed" }`.** Even from the first insert, and single-device reads still go to one shard. But anything over a whole tenant asks every shard. It fits better if tenants are few and huge, or if devices are not commissioned in blocks.

**Measured** (`scripts/shard-lab.ts` on `infra/sharding/compose.yml`: MongoDB 8.3.18, a config server and 3 shards, each a one-node replica set, behind one mongos, all in the one Docker VM). For each key: a fresh sharded collection with the app's schema and index; 3 days of history for 1,000 devices of 10 tenants (864,000 readings, chunk size lowered to 1 MB so there is something to balance); a wait until the balancer reports the collection balanced (5 to 60 s); then 60 rounds of one reading per device at the current time, as the ingest writes them, with the balancer paused. Each shard's insert counter says where the live readings went. Counting documents on each shard would also count the copies a migration leaves behind until the range deleter removes them. Then `explain` through mongos shows how many shards each of the app's queries asks. Two runs gave the same distribution.

| Shard key                      | Buckets per shard        | 60,000 live readings, per shard | Latest, one device | Series, one device, 24 h | One tenant, all devices, 24 h | Everyone, last hour (the rollup) |
| ------------------------------ | ------------------------ | ------------------------------- | -----------------: | -----------------------: | ----------------------------: | -------------------------------: |
| `ts`                           | 23,000 / 23,000 / 27,000 | **0 / 0 / 100 %**               |           3 shards |                        1 |                             1 |                                1 |
| `meta.tenantId, meta.deviceId` | 23,360 / 26,280 / 23,360 | 32 / 36 / 32 %                  |                  1 |                        1 |                             2 |                                3 |
| `meta.deviceId` hashed         | 24,747 / 23,798 / 24,455 | 34 / 33 / 34 %                  |                  1 |                        1 |                             3 |                                3 |

The insert counters showed 61,000 for 60,000 readings on every key; the shares are of what they counted. The live inserts ran at 21,600 to 22,000 readings/s with `ts`, 32,200 to 34,100 with tenant and device, and 36,000 to 39,900 hashed. All three shards share one VM, so a cluster with a machine per shard would separate them more. The app itself started against mongos with no errors (`MONGODB_URI` pointing at it): `device_changes` (capped, followed with a tailable cursor) and the collections with unique indexes stay unsharded on the database's primary shard.

## Load: what breaks first

`bun run demo:sim 2000` breaks nothing. Going higher, the first limit was not a CPU: it was Mosquitto's QoS 1 window to the ingest, at about 70,000 telegrams/s. The rest piled up in Mosquitto's queue. Raising the window on a test broker moved the limit to Node's one thread, at about 100,000/s. MongoDB reached a full core first only with many devices, and the growing batches kept it from falling behind.

**How.** The ingest runs as the benchmarks run it (`node dist/main.js`, defaults: MQTT through Mosquitto, acknowledged on receipt, batches of 500 or 1 s), and `scripts/simulate.ts` publishes from the same machine, 45 s per step. `scripts/load-watch.ts` prints every 5 s: `/ingest/stats` as rates; CPU of the ingest and the simulator (`ps`) and of MongoDB and Mosquitto (their cgroups); the ingest's event-loop delay (`scripts/loop-delay.mjs`, loaded with `node --import`, so the app is unchanged); and Mosquitto's `$SYS` counters (queued and dropped messages). One machine in my home lab (Apple M6, 12 cores; MongoDB and Mosquitto in Docker in a VM with 8 CPUs and 10 GiB), so compare rows with each other, not with `bench/`: the ingest used a quarter of a core at 25,000/s here, where the benchmarks' laptop drained 24,000/s with a whole one (bench section 2). Every 5 s sample is in `docs/results/load.jsonl`; the table shows the range over the steady part of each step.

40 devices (`.demo.json`, what `demo:sim` uses), Mosquitto as in `infra/mosquitto.conf` (`max_inflight_messages 20`):

| Offered/s |        Received/s |   Ingest (Node) |   MongoDB | Mosquitto | Event loop p99 |       Queued in Mosquitto |
| --------: | ----------------: | --------------: | --------: | --------: | -------------: | ------------------------: |
|     2,000 |       1,956–1,980 | 0.09–0.12 cores | 0.05–0.08 | 0.03–0.05 |     2.3–2.7 ms |                     ≤ 238 |
|    10,000 |       9,690–9,923 |       0.23–0.26 | 0.15–0.17 | 0.12–0.15 |     2.2–2.7 ms |                     ≤ 497 |
|    25,000 |     24,344–24,808 |       0.21–0.26 | 0.20–0.22 | 0.11–0.15 |     2.3–2.4 ms |                   ≤ 1,816 |
|    50,000 |     47,661–49,486 |       0.44–0.48 | 0.44–0.50 | 0.32–0.40 |     2.1–2.4 ms |                   ≤ 3,771 |
|   100,000 | **66,205–74,351** |       0.68–0.71 | 0.79–0.83 | 0.41–0.47 |     0.5–0.7 ms | **1,070,283 and growing** |

- **The broker's window to the ingest.** Mosquitto sends a QoS 1 subscriber at most `max_inflight_messages` unacknowledged messages, here 20. The ingest acks on receipt, so delivery runs at 20 messages per round trip, which here (through the VM's port forwarding) came to about 70,000/s. Nothing was out of CPU. Mosquitto queued the rest for the ingest (a million messages after 45 s) and would start dropping at `max_queued_messages`, 2,000,000 here, 1,000 in Mosquitto's own default. Publishers don't notice: their PUBACK came from the broker long before. When the simulator stopped, the ingest drained the queue at 77,000 to 81,000/s, faster with no publishing to share the broker with.
- **Raising the window** (a second Mosquitto on another port, `max_inflight_messages 1000`; `infra/mosquitto.conf` and the benchmarks unchanged). At 100,000/s offered, the ingest kept up: 93,500 to 99,200 received, nothing left in Mosquitto's queue, MongoDB down to 0.14–0.18 cores, because bigger batches mean fewer bucket writes. The cost moved into Node: event-loop p99 31–40 ms (1,000 messages arrive in one go), up to 9,800 telegrams waiting in the batch buffer, 330 to 500 MB of memory. At 200,000/s offered, Node broke: 1.1 to 1.3 cores (its main thread plus garbage collection), 79,000 to 135,000/s stored, event-loop p99 0.2 to 0.65 s, up to 307,000 telegrams in its buffer and 1.75 GB of memory. Mosquitto, at up to 0.99 cores, filled its queue to 2,000,000 and **dropped 2,057,369 messages**.
- **More devices make MongoDB the busy one** (2,000 devices, seeded with `DEMO_FILE=.demo-2k.json bun run demo:seed 2000`). One reading per device per batch is the time series' worst case (bench section 1). MongoDB reached 0.85–0.98 cores from 25,000/s, about all one serial `insertMany` stream can use. It still didn't fall behind: while one insert runs, the next batch keeps filling, so flushes fell from 19 a second to 4 and each one carried more readings per device. At 50,000/s it kept up with 5,000 to 18,000 telegrams waiting and up to 770 MB in Node; at 100,000/s with the wider window, Node's event loop gave out first again (p99 up to 338 ms, 1.25 GB).

| 2,000 devices |    Received/s | Ingest (Node) |       MongoDB | Flushes/s | Waiting in the buffer | Event loop p99 |
| ------------: | ------------: | ------------: | ------------: | --------: | --------------------: | -------------: |
|         2,000 |   1,938–1,979 |     0.11–0.19 |     0.16–0.21 |   5.9–6.3 |                 ≤ 478 |     4.3–5.5 ms |
|        10,000 |   9,707–9,909 |     0.29–0.35 |     0.34–0.42 | 18.4–19.0 |                 ≤ 484 |     4.1–5.6 ms |
|        25,000 | 24,301–24,861 |     0.29–0.31 | **0.85–0.98** | 13.7–23.8 |               ≤ 3,315 |     2.9–4.4 ms |
|        50,000 | 48,064–49,472 |     0.51–0.60 |     0.88–0.98 |   3.6–6.6 |              ≤ 18,273 |    8.8–18.9 ms |

**What changed after this** (24 December):

- **The MQTT ingest's buffer has a ceiling now.** `INGEST_MAX_PENDING` (default 100 batches, 50,000 readings): when that many readings wait to be stored, the listener stops reading from the broker and reads again at half (`src/common/mqtt-pause.ts`). It holds back mqtt.js's "read the next packet" callback, so TCP pushes back and the broker keeps the rest in its queue, where it is counted and, if it overflows, dropped visibly instead of piling up in Node. The 200,000/s run again, with the window at 1,000: at most 50,181 readings waiting, 470 to 680 MB, event-loop p99 21 to 159 ms, 96,000 to 123,000 stored per second, 112 pauses; Mosquitto filled its 2,000,000 queue and dropped 1,148,141. The benchmarks never reach it: a 600,000-telegram drain (`scripts/bench-kafka.ts drain --source mqtt`) peaked between 25,000 and 30,000 waiting, and four interleaved runs each measured 73,647 to 78,534/s before the change and 75,959 to 79,470/s after, with no pause. A default of 50 batches did pause during drains, and a first version that counted with an extra promise per telegram cost about 3 %: the count now comes from the processor (`waiting`, `onBatchDone`).
- **Mosquitto on the Kafka path reports what it drops** (its metrics sidecar and three alerts, "Alerts" under "Kafka and Flink"), and its memory limit went to 512 MiB.
- **The RabbitMQ path, which production runs**, on the dev namespace (`sensorgrid-dev`, same manifests as prod, HPA 1 to 4, `INGEST_DEDUPE=key`), 2,000 devices, the simulator in a pod beside RabbitMQ so a port-forward wasn't the limit, 60 s per step. Samples in `docs/results/load-k8s.jsonl`:

  | Offered/s |       Queue, at most | Ingest pods | Memory per ingest pod |                                  MongoDB, at most |
  | --------: | -------------------: | ----------: | --------------------: | ------------------------------------------------: |
  |     2,000 |                  981 |           2 |           103–162 MiB |                               0.16 cores, 318 MiB |
  |     5,000 |                  981 |           2 |           121–186 MiB |                               0.31 cores, 409 MiB |
  |    10,000 | 11,138, then drained |           4 |           136–205 MiB |                                1.2 cores, 539 MiB |
  |    20,000 |          **307,371** |           4 |           127–207 MiB | 2.1 cores, then **OOM-killed** at its 1 GiB limit |

  MongoDB breaks first here, by memory: the dedupe key adds a unique-index write to every telegram, and four pods each send batches of up to 5,000. The ingest's memory stayed flat throughout, MongoDB down included: RabbitMQ never hands out more than `AMQP_PREFETCH` (5,000) unacknowledged telegrams per pod, and the queue showed exactly 20,000 unacknowledged with four pods. The quorum queue held the rest (307,371), nothing was dead-lettered, and everything was stored once MongoDB was back. Production's MongoDB had the same 1 GiB limit; since 24 December its limit is 2 GiB (a patch in the prod overlay; dev and the Kafka namespace keep 1 GiB). Re-run below. At 20,000/s the test also saturated the shared node (6 of its 8 cores): Argo CD's server and repo server, metrics-server and the sealed-secrets controller each restarted once, production's pods didn't, and I went no higher. A 40,000/s step had started; its simulator pod was OOM-killed, and I stopped there.

  **Run again the same day**, after prod's MongoDB went to 2 GiB and the VM from 10 to 12 GiB. Same setup, with dev's MongoDB raised to 2 GiB to match prod for the run, and a guard that would have stopped the simulator if a prod pod went unready, a prod alert fired, or the node stayed above 90% CPU (it never did):

  |                 Offered/s |                           Queue, at most | Ingest pods | Memory per ingest pod |    MongoDB, at most | Node CPU, at most |
  | ------------------------: | ---------------------------------------: | ----------: | --------------------: | ------------------: | ----------------: |
  |                    10,000 |                                    2,108 |           3 |           104–212 MiB | 0.54 cores, 466 MiB |              26 % |
  |                    20,000 |    37,659, drained before the step ended |           4 |            95–215 MiB |  2.5 cores, 671 MiB |              60 % |
  | 30,000 (27,800 delivered) | **126,136**, drained 33 s after the step |           4 |           139–308 MiB |  2.6 cores, 833 MiB |              84 % |

  No OOM kill this time, and MongoDB never passed 833 MiB, so the first run's OOM at 20,000/s did not repeat even within 1 GiB; what made the first run's memory climb wasn't pinned down. The limit now is CPU: MongoDB at about 2.5 cores sets a sustained rate between 20,000 and 30,000/s, and above that the quorum queue absorbs the excess until the load drops. I stopped at 30,000/s, where the shared node reached 84 % CPU. Samples in `docs/results/load-k8s.jsonl` (`"run": 2`).

## RabbitMQ ingest (`INGEST_SOURCE=amqp`)

The default path is the one the benchmarks measured: Mosquitto, and the app subscribes over MQTT. The other path puts a durable queue between the gateways and the app:

```
gateway ──MQTT gateways/<gw>/telegrams──▶ RabbitMQ MQTT plugin (:1883)
                                              │  amq.topic, routing key gateways.<gw>.telegrams
                                              ▼
                              quorum queue sensorgrid.telegrams ──(6th failure)──▶ sensorgrid.dead ──▶ sensorgrid.telegrams.dead
                                              │  AMQP, manual acks, prefetch 2 × batch
                                              ▼
                     AmqpConsumer ──▶ TelegramProcessor (same decode, batch, write as before)
```

Gateways don't change: they still publish MQTT, now to RabbitMQ's MQTT plugin. The topology is in `infra/rabbitmq/definitions.json`.

Three users, each with only what it needs (`infra/rabbitmq/rabbitmq.conf`): `gateway` can publish to `gateways/<gw>/telegrams` and nothing else (no reading, no other topic); `sensorgrid`, the app, can only consume `sensorgrid.telegrams` (it can't publish, declare or read the dead letters); `admin` is for the UI. Anonymous logins are off on every protocol, and messages over 64 KiB are refused. Locally each password is the user's name.

```bash
docker compose --profile rabbitmq up -d   # AMQP :5673, MQTT :1886, UI http://127.0.0.1:15673 (admin / admin)
INGEST_SOURCE=amqp AMQP_URL=amqp://sensorgrid:sensorgrid@127.0.0.1:5673 bun run start:dev
SIM_MQTT_URL=mqtt://gateway:gateway@127.0.0.1:1886 bun run demo:sim 50
```

Why a queue:

- **Ack after write is built in.** Each telegram is acked by delivery tag once its batch is in MongoDB, and a crash hands everything unacked back to the queue. The MQTT path needs a hack for that (wrapping mqtt.js's packet writer, `INGEST_ACK=after-write` in `mqtt-listener.ts`), and Mosquitto's in-flight window caps the batch size.
- **Competing consumers.** Several app instances on one queue split the telegrams, with no MQTT shared subscription (`$share/...`) to configure. That's how the Kubernetes setup below scales.
- **A dead-letter queue.** A telegram whose batch fails to insert is nacked and requeued. With `x-delivery-limit` 5 the quorum queue redelivers it 5 times, then moves it to `sensorgrid.telegrams.dead` (header `x-death` reason `delivery_limit`) instead of retrying forever. Malformed telegrams never get there: they are acked and counted as `invalid`, as before. A MongoDB outage longer than a few minutes does: the telegrams a pod holds (at most a prefetch's worth; the rest wait in the queue) fail their batch 6 times and are dead-lettered. On k3s with MongoDB scaled to 0, 30 telegrams were all in the dead-letter queue within about 4 minutes. Once the database is back, move them to the main queue, with "Move messages" on the dead-letter queue's page in the UI (the shovel plugins are enabled for this), or with one API call:

  ```bash
  curl -u admin:admin -X PUT http://127.0.0.1:15673/api/parameters/shovel/%2F/replay-dead \
    -H 'content-type: application/json' -d '{"value":{"src-uri":"amqp://","src-queue":"sensorgrid.telegrams.dead",
    "src-delete-after":"queue-length","dest-uri":"amqp://","dest-exchange":"amq.topic"}}'
  ```

  Through `amq.topic`, each telegram keeps its routing key and so its gateway. "Move messages" sends them straight to a queue, so the routing key becomes the queue's name, and the consumer then reads the gateway from the `x-death` header. On k3s, all 30 were stored after the replay (27 readings, as many as the simulator's count of distinct readings).

- **`AMQP_PREFETCH` must be at least the batch size.** Telegrams stay unacked until their batch is written, so with a prefetch below `INGEST_BATCH` a batch never fills: every flush waits `INGEST_FLUSH_MS`, and throughput is capped at prefetch per flush window. The default is ten batches, so the next batch fills while one is being written, and grows large enough for MongoDB to group several readings per device (measured below).

Checked in the home lab: `kill -9` of the app while 200 telegrams/s were arriving lost nothing (5,843 readings sent, 5,843 stored). A graceful stop (SIGTERM) stops consuming, writes the last batch, acks it, and only then closes. One detail found doing this: on a quorum queue, acks sent just before the channel closes can be lost, and those telegrams come back as duplicates (67 of 100 in a test). So shutdown makes one round trip (`checkQueue`) after the last acks. Copies still happen when a crash lands between the insert and the acks; `INGEST_DEDUPE=key` drops them.

The costs: one more broker to run and watch, and a hop per telegram. A quorum queue on a single node has no replicas to make it safer and is slower than a classic queue (oee-lab measured 9,000 to 9,800 messages/s replayed against 15,000 for classic). It pays off with a three-node cluster.

**Backlog drain** (`bun scripts/bench-kafka.ts drain --source amqp`, same method and machine as the Kafka benchmarks below; 200,000 telegrams from 1,000 devices published over the MQTT plugin, then one ingest process; raw results in `docs/results/kafka.jsonl`). The MQTT drain, run in the same session, did 70,225 to 72,595/s.

| `AMQP_PREFETCH`                    | Quorum queue (telegrams/s)                              | Classic queue    | Readings per MongoDB commit |
| ---------------------------------- | ------------------------------------------------------- | ---------------- | --------------------------: |
| 1,000 (2 batches, the old default) | 15,610 to 17,662 (6 runs)                               | 16,998 to 17,878 |                           1 |
| 5,000 (10 batches, the default)    | 34,716 to 45,600 (6 runs)                               | 32,552 to 35,855 |                         2–3 |
| 10,000                             | 48,031 to 60,588                                        |                  |                           4 |
| 20,000                             | 21,358 to 29,032 in 7 of 10 runs, 57,988 to 71,788 in 3 | 45,652 to 50,659 |                         4–8 |
| 5,000, 3 ingest processes          | 51,335 / 54,735 (0.28 to 0.32 cores each)               |                  |                           2 |

The prefetch caps the batch exactly as `KAFKA_IN_FLIGHT` does on the Kafka path: with the default, every batch is the configured 500 telegrams, one reading per device bucket. At 20,000 the quorum queue sometimes delivered the first 20,000, then 1 to 4 telegrams a second for about 6 s after they were all acked, then resumed at full speed; the classic queue never did in these runs. Not explained yet. So the default is now 10 batches (5,000), not 20. The price is more redelivered duplicates after a crash, which `INGEST_DEDUPE=key` (set in Kubernetes) drops.

## Kafka and Flink (`INGEST_SOURCE=kafka`)

A third path, shaped like a larger IoT platform's: MQTT at the edge, Kafka as the log in the middle, Flink for stream processing. It runs locally (`docker compose --profile kafka`) and in its own namespace on Kiri's k3s (`sensorgrid-kafka`). Production and the `sensorgrid-dev` namespace stay on RabbitMQ, and the default `mqtt` path that `bench/` measured is unchanged.

```
gateway ──MQTT──▶ Mosquitto ──$share/kafka-bridge──▶ MQTT-to-Kafka bridge (src/bridge.ts, 2 replicas)
                                                       │  key = EURID, header gateway; MQTT ack after Kafka's
                                                       ▼
                                      topic sensorgrid.telegrams (6 partitions, 7 days)
                                                       │  consumer group sensorgrid-ingest
                                                       ▼
            KafkaConsumer ──▶ TelegramProcessor (same decode and batch) ──▶ MongoDB readings
                                                       │  and, before the offsets are committed:
                                                       ▼
                                      topic sensorgrid.readings (decoded, keyed by device)
                                                       │  consumer group sensorgrid-flink
                       Flink job (flink/): drop repeats ─┬─▶ room stats per window ──▶ sensorgrid.room-stats
                                                         └─▶ door open too long ────▶ sensorgrid.alerts
                                                       │  consumer group sensorgrid-results
                                                       ▼
            StreamResultsConsumer ──▶ MongoDB room_stats, alerts ──▶ GET /rooms/stats, GET /alerts
```

### Components

| Part                 | Code                                                        | What it does                                                                                                                                                                                                                                                                                                                                                                                   |
| -------------------- | ----------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Mosquitto            | `infra/mosquitto.conf`, `k8s/overlays/kafka/mosquitto.conf` | The MQTT broker gateways publish to (`gateways/<gw>/telegrams`, QoS 1), as on the default path                                                                                                                                                                                                                                                                                                 |
| MQTT-to-Kafka bridge | `src/bridge.ts`, `src/bridge/`                              | Kafka has no MQTT listener, so this forwards each telegram as it is, keyed by EURID, with the gateway in a header. A separate entry point in the same image (`dist/bridge.js`), with `/health`, `/ready` (connected to MQTT) and `/stats`. Production would use a Kafka Connect MQTT source or the broker's own Kafka integration (EMQX, HiveMQ); this one is ~100 lines to show the ack chain |
| Kafka                | `docker-compose.yml`, `k8s/overlays/kafka/kafka.yaml`       | One KRaft node (broker and controller, no ZooKeeper), Apache Kafka 4.2. Topic auto-creation off: `infra/kafka/create-topics.sh` makes them                                                                                                                                                                                                                                                     |
| Ingest               | `src/ingest/kafka-consumer.ts`, `src/common/kafka.ts`       | The app with `INGEST_SOURCE=kafka`: a consumer group on the telegrams; the same `TelegramProcessor` as MQTT and AMQP decodes, batches and writes. `ReadingsPublisher` then publishes each stored batch to the readings topic                                                                                                                                                                   |
| Flink job            | `flink/` (Java 21, Maven, Flink 2.3)                        | Reads the readings, drops repeats, computes room stats and door alerts, writes them to two topics. Application mode: the JobManager runs the job's `main()`                                                                                                                                                                                                                                    |
| Results consumer     | `src/analytics/stream-results.consumer.ts`                  | With `KAFKA_RESULTS=1` (the ingest pods): stores the job's results in MongoDB (`room_stats`, `alerts`), upserting by their ids                                                                                                                                                                                                                                                                 |
| API                  | `src/analytics/analytics.controller.ts`                     | `GET /rooms/stats`, `GET /alerts`, tenant-scoped like everything else                                                                                                                                                                                                                                                                                                                          |
| Kafka client         | `@platformatic/kafka`                                       | Pure TypeScript (no native addon, so it runs on Bun and in the Alpine image on arm64); its `process()` commits offsets only for finished messages                                                                                                                                                                                                                                              |

### Topics and messages

| Topic                   | Partitions | Kept    | Key              | Written by | Read by (group)                         |
| ----------------------- | ---------- | ------- | ---------------- | ---------- | --------------------------------------- |
| `sensorgrid.telegrams`  | 6          | 7 days  | EURID            | bridge     | ingest (`sensorgrid-ingest`)            |
| `sensorgrid.readings`   | 6          | 7 days  | EURID            | ingest     | Flink (`sensorgrid-flink`)              |
| `sensorgrid.room-stats` | 3          | 30 days | `tenantId\|room` | Flink      | results consumer (`sensorgrid-results`) |
| `sensorgrid.alerts`     | 3          | 30 days | EURID            | Flink      | results consumer (`sensorgrid-results`) |

Partitions cap parallelism: up to 6 ingest pods share the telegrams, Flink reads the readings with up to 6 parallel tasks. Keying by device keeps each device's messages in order on one partition. On k3s every partition has 3 replicas on three brokers and needs 2 in sync to take a write (`min.insync.replicas=2`; the producers send `acks=all`); docker compose runs one broker, replication factor 1.

Telegrams are the gateway's JSON as it was published (`{"senderId","rorg","data","rssi","receivedAt"}`), header `gateway`. The other three have Avro schemas in `schemas/`, which both sides read: Avro through a schema registry on k3s, JSON without one (compose, the benchmarks). The fields, shown as JSON:

```jsonc
// sensorgrid.readings
{ "id": "0581A3F2|1797850000|{\"temperatureC\":14.9}",  // MongoDB's dedupe key: device, time slot, values
  "tenantId": "6b28…", "deviceId": "0581A3F2", "eep": "A5-02-05",
  "room": "Floor 1",            // the device's location; null without one
  "ts": 1797850000123,          // the gateway's receive time, epoch ms: Flink's event time
  "values": { "temperatureC": 14.9 }, "gatewayId": "gw-1", "rssi": -61 }

// sensorgrid.room-stats
{ "id": "6b28…|Floor 1|1797849900000", "tenantId": "6b28…", "room": "Floor 1",
  "windowStart": 1797849900000, "windowEnd": 1797850200000, "readings": 533, "devices": 14,
  "fields": { "temperatureC": { "avg": 20.71, "min": 18.8, "max": 22.4, "count": 282 } },
  "flags":  { "motion": { "share": 0.54, "count": 114 } } }

// sensorgrid.alerts: "door-open" when raised, "door-closed" when it ends (same id)
{ "id": "EC2B000B|1797849527753", "type": "door-open", "tenantId": "6b28…",
  "deviceId": "EC2B000B", "room": "Floor 3", "openedAt": 1797849527753, "at": 1797849647753 }
```

### Schemas and the registry

The readings go from TypeScript to Java and the results back, so the two sides have to agree on the fields. `schemas/reading.avsc`, `room-stats.avsc` and `alert.avsc` say what they are; the app imports them (`src/common/schema-registry.ts`) and the Flink job packages them into its jar (`Avro.java`), so there is one copy.

With `SCHEMA_REGISTRY_URL` set (k3s), every producer registers its topic's schema under `<topic>-value` before its first message, and writes Avro in the registry's wire format: a zero byte, the schema id (4 bytes), the Avro binary. A reader fetches the writer's schema by that id (once per id) and reads with its own, so a field added on one side with a default is dropped or filled on the other (Avro schema resolution). The registry checks every new version against the ones before (`BACKWARD`): a producer with a schema older readers can't read fails at its first send, with the registry's reason ("Incompatible schema … Incompatibilities: battery"), and nothing is written. Without the URL, the same code writes JSON, which is what compose and the benchmarks measured.

- **The registry** is [Karapace](https://github.com/Aiven-Open/karapace) (`k8s/overlays/kafka/schema-registry.yaml`), which speaks the Confluent Schema Registry API. It keeps the schemas in a compacted Kafka topic, `_schemas`, with 3 replicas like the others, so its pod keeps nothing and a new one reads the topic back. HTTPS with the lab CA, its own Kafka user (`registry`, ACLs on `_schemas` and its groups only), and basic auth per client: `ingest` may write `sensorgrid.readings-value` and read the results' subjects, `flink` the other way round (`schema-registry-permissions.json`). Karapace answers a write to a subject the user may only read with 404, not 403; nothing is registered.
- **A registry that is down** stops only what needs it: a producer's first registration and a reader's first look at a schema id. Both are cached, so running pods carry on. A pod started during the outage can't publish: ingest stores the batch in MongoDB but doesn't commit its telegrams, and publishes them when the registry is back. A record the reader can't decode (not the wire format, an id the registry doesn't know, cut short) is skipped like a malformed JSON one; a registry that can't be asked is an error, so the message is retried rather than skipped. A new registry reports healthy a few seconds before it takes writes (it refuses them with "Error while forwarding the request to the master" until it has elected itself primary); a producer's first send fails and is retried in the same way.
- **Switching** a running deployment from JSON to Avro loses nothing: in Avro mode the readers still take JSON (a first byte of `{`, which the wire format never starts with), so whatever was on the topics, or comes again from Flink's last checkpoint, is read.
- **Changing a schema:** add fields with a default (`["null", …]` with `"default": null`, or a value). Change the `.avsc`, deploy the readers first if they need the field, then the writers. Renaming or removing a field without a default, or changing its type, is refused by the registry.

### Delivery: no step lets go before the next one has it

1. **Gateway to bridge.** QoS 1 on a persistent MQTT session. The bridge holds each PUBACK until Kafka has the telegram (`src/common/mqtt-acks.ts`, the same trick as `INGEST_ACK=after-write`). A failed send drops the MQTT connection, and the broker sends the unacknowledged telegrams again.
2. **Bridge to Kafka.** Idempotent producer, `acks=all`: a retry can't write a message twice.
3. **Kafka to MongoDB.** Kafka has no per-message ack, only a committed offset per partition ("everything before this is done"), and telegrams finish out of order: a dropped one at once, a stored one when its batch is written. So `ConsumeLoop` commits each partition only up to the last offset below which every telegram is stored **and** published to the readings topic. A crash or a failed batch redelivers from the committed offset, and `INGEST_DEDUPE=key` drops what MongoDB already has.
4. **Readings to Flink.** The readings topic is at least once: a redelivered batch is published again. Skipping MongoDB's duplicates there would lose readings whose first publish failed. So every reading carries MongoDB's dedupe key as `id`, and the Flink job keeps the first per id (keyed state with a one-hour TTL). Copies from several gateways go the same way.
5. **Flink to the results.** State is exactly once (checkpoints every 30 s). The Kafka sinks are at least once: after a failure the job replays from its last checkpoint and may write a result again. Results have ids and the app upserts by them, so a repeat changes nothing. Exactly-once sinks would need Kafka transactions and `read_committed` consumers, with results held back until each checkpoint.

The one known gap is the existing one: `INGEST_DEDUPE=key` claims a reading's key before inserting it, and a crash between the two loses that reading on redelivery (`ReadingsWriter.claimKeys`).

### The Flink job

`SensorgridJob` builds the pipeline. Settings are environment variables: `KAFKA_BROKERS`, the topic names, `ROOM_STATS_WINDOW_SECONDS` (300), `DOOR_OPEN_ALERT_SECONDS` (600), `OUT_OF_ORDERNESS_SECONDS` (30), `IDLENESS_SECONDS` (60), `DEDUPE_TTL_SECONDS` (3600), `FLINK_GROUP_ID` (`sensorgrid-flink`). Compose and k8s set 60 s windows and a 120 s alert threshold, so a demo shows results within minutes.

- **Event time.** Timestamps are the gateway's, and watermarks are made per Kafka partition inside the source: 30 s out of order allowed, and a partition quiet for a minute stops holding the watermark back. Replaying last week's readings gives last week's windows and alerts, at the right times. The cost: with no new readings the watermark stands still, so the last window and any pending alert wait for the next readings.
- **Drop repeats** (`DropRepeats`): keyed by reading id, one flag per id with a TTL.
- **Room stats** (`RoomStatsAggregate`, `RoomStatsWindow`): readings with a room, keyed by tenant and room, tumbling windows. An `AggregateFunction` folds each reading into running sums as it arrives (a window keeps one small accumulator, not its readings): average, min and max per number, share of true per yes/no field, readings and devices. Readings that arrive after their window closed go to a side output and the `lateReadings` metric, not into the stats.
- **Doors left open** (`DoorOpenAlert`): contact sensors (`D5-00-01`), keyed by device. A `KeyedProcessFunction` remembers the reading that opened the door and sets an event-time timer at opened + threshold. If it fires, "door-open"; when the door closes after that, "door-closed". A short opening cancels the timer; a closed reading older than the opening is ignored.
- **Operator ids are fixed** (`uid(...)`), so a savepoint still restores after the job changes.
- **Tests** (`mvn verify` in `flink/`, also in CI): JSON and Avro (with an in-memory registry: schema resolution, skipped records, a registry that is down), the aggregate, and `DropRepeats` and `DoorOpenAlert` in Flink's operator test harness, with real keyed state, watermarks and timers.

### API

Both need the tenant's `x-api-key`, and return only that tenant's data. They're empty unless the Kafka path runs, since nothing else computes them.

```bash
curl -H "x-api-key: $KEY" "localhost:3000/rooms/stats?room=Floor%201&from=2026-12-21T10:00:00Z&limit=50"
#   newest window first; room optional; from/to default to the last 24 h (31 days at most); limit 1..2000 (288)
curl -H "x-api-key: $KEY" "localhost:3000/alerts?state=all"
#   state=open (default: not closed yet) or all; limit 1..1000 (100)
```

### Running it locally

```bash
docker compose --profile kafka up -d      # Kafka :9095, topics, Flink (UI http://127.0.0.1:8083), Kafka UI http://127.0.0.1:8085
INGEST_SOURCE=kafka KAFKA_BROKERS=127.0.0.1:9095 KAFKA_RESULTS=1 INGEST_DEDUPE=key bun run start:dev
PORT=3001 MQTT_URL=mqtt://127.0.0.1:1884 KAFKA_BROKERS=127.0.0.1:9095 bun run start:bridge   # another shell
bun run demo:seed && bun run demo:sim 50  # the simulator's doors keep their state; some stay open for minutes
curl -H "x-api-key: $KEY" "localhost:3000/rooms/stats"
curl -s localhost:3001/stats                                  # the bridge: received, forwarded, failed
curl -H "x-admin-token: change-me" localhost:3000/ingest/stats
```

The compose Mosquitto allows 20 unacknowledged messages per client (kept for `bench/`), and the bridge holds each ack until Kafka has the telegram, so locally the bridge falls behind somewhere between 1,000 and 3,000 telegrams/s (see "Benchmarks"); the k8s overlay's broker allows 1,000. `docker compose --profile kafka stop` stops it; the topics and Flink's checkpoints are in the `kafka-data` and `flink-data` volumes. Compose's Flink has no HA: a JobManager restart starts the job again from the group's committed offsets, without its state.

### On Kubernetes (`sensorgrid-kafka`)

`k8s/overlays/kafka` is the base app with RabbitMQ removed and the Kafka path added; `skaffold run -p kafka` builds both images and deploys it, `skaffold delete -p kafka` removes it (see "Dev: Skaffold" for the port-forwards). It needs about 3 GB of memory on top of the other namespaces: its pods used 3.0 GiB on 23 December with three brokers, and request 4.8 GiB.

| What                                      | Kind                                         | Notes                                                                                                                                                                                                                                                            |
| ----------------------------------------- | -------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `kafka`                                   | StatefulSet (3), headless Service, PVCs, PDB | KRaft, each node a broker and a controller (node id = pod ordinal + 1), uid 1000, 384 MB heap, fixed `CLUSTER_ID` so the volumes match after a restart; the PDB lets one go at a time                                                                            |
| `kafka-topics`                            | Job                                          | Runs `infra/kafka/create-topics.sh` (the same script as compose), then `kafka-users.sh` (SCRAM users and ACLs), as the admin client. A Job's spec can't change: delete it to run a changed one                                                                   |
| `mosquitto`                               | Deployment, Service :8883                    | MQTT over TLS, a password per user and an ACL (`mosquitto.conf`, `mosquitto.acl`), `max_inflight_messages 1000` so the bridge's held acks don't stall it. A sidecar (`src/broker-metrics.ts`) reads `$SYS` over a localhost-only listener and serves it on :9234 |
| `mqtt-kafka-bridge`                       | StatefulSet (2), headless Service            | A StatefulSet for stable pod names: each name is its MQTT client id, so a restarted bridge resumes its persistent session. The two share the telegrams through a shared subscription                                                                             |
| `sensorgrid-ingest`                       | Deployment (HPA 1 to 4)                      | `INGEST_SOURCE=kafka`, `INGEST_DEDUPE=key`, `KAFKA_RESULTS=1`                                                                                                                                                                                                    |
| `flink-jobmanager`                        | Deployment (1, Recreate), Service            | Application mode; RPC 6123, blob 6124, UI 8081                                                                                                                                                                                                                   |
| `flink-taskmanager`                       | Deployment (1, Recreate)                     | 2 slots, parallelism 2                                                                                                                                                                                                                                           |
| `garage`                                  | StatefulSet (1), Service, PVC                | [Garage](https://garagehq.deuxfleurs.fr), an S3 store: Flink's checkpoints and HA files in bucket `flink`. `metadata_fsync` and `data_fsync` on, so an object is on disk before the PUT returns                                                                  |
| `garage-setup`                            | Job                                          | `garage-setup.sh` through Garage's admin API: layout, bucket, Flink's key. Checks before each step, so it can run again                                                                                                                                          |
| `schema-registry`                         | Deployment, Service :8081, SealedSecrets     | Karapace: the Avro schemas of the readings and results, in the Kafka topic `_schemas`; HTTPS and a user per client (see "Schemas and the registry")                                                                                                              |
| `prometheus`, `kafka-exporter`            | Deployment, Service                          | Flink's metrics (its Prometheus reporter, :9249 on every Flink pod), consumer lag and Mosquitto's dropped and queued messages; the alert rules in `alerts.yml`. UI on 9094 through Skaffold                                                                      |
| `alertmanager`                            | Deployment, Service, SealedSecret            | Sends firing and resolved alerts to Telegram. UI on 9095 through Skaffold                                                                                                                                                                                        |
| `flink` + `flink-ha`                      | ServiceAccount, Role, RoleBinding            | Kubernetes HA: get, list, watch, create, update, patch and delete ConfigMaps in this namespace, nothing else                                                                                                                                                     |
| `sensorgrid-api`, `mongo`, `mongo-backup` | as in the base                               |                                                                                                                                                                                                                                                                  |

**Kubernetes HA for Flink.** The JobManager keeps its leadership and a pointer to the latest checkpoint in ConfigMaps (`sensorgrid-flink-…`). A new JobManager reads them and resumes the job from that checkpoint, under the same job id, instead of starting over. The TaskManagers find the JobManager the same way. That's why the Flink pods, alone in the cluster, mount a service account token.

**Checkpoints on S3, and why.** The pointer in the ConfigMap leads to a small file in `high-availability.storageDir`, which leads to the checkpoint. Both used to sit on a `local-path` volume. On 22 December 2026 the node went down while checkpoint 1700 was being written: the checkpoint itself was complete, but the HA file pointing at it was left empty (0 bytes; most likely created but not yet synced to disk when the VM stopped). Every JobManager start read it, failed with an `EOFException`, and exited; it restarted 248 times over about 21 hours before anyone looked, and room statistics and alerts would have stopped meanwhile. Nothing was lost this time, because no telegrams arrived during the outage (Flink's consumer lag was 0) and checkpoint 1700 was intact: the job was restored from it by hand ("When the JobManager won't start", below). Now both live in Garage: an S3 PUT either stores the whole object or nothing, and Garage syncs it to disk before answering. `scripts/flink-chaos.ts` kills the Flink pods and Garage mid-checkpoint and checks that the job always resumes from a checkpoint (see "Checked"); it can't cut the node's power, which is the case the sync settings cover. A checkpoint that fails because Garage is briefly away doesn't restart the job (up to 3 in a row are tolerated).

**It happened again, one layer up.** On 23 December at 16:33:51 UTC the node went down again (every pod's last stop), 28 s after checkpoint 3294 completed. Garage had 3294's file (`chk-3294/_metadata`, 16:33:23), but the HA ConfigMap still named checkpoint 3293, whose file had already been deleted as superseded. So the JobManager could not start, and the job stood still for about 8.5 hours until it was found on 24 December (while testing the Mosquitto alerts) and restored from `chk-3294` by hand. Kafka keeps 7 days, so Flink re-read everything since 16:33 and nothing was lost.

The cause was k3s's datastore. Kiri's log shows the VM crashed at 16:33:30 ("the VM stopped unexpectedly"), and k3s keeps the Kubernetes API's state in SQLite through kine. Kine opens that database in WAL mode with `_synchronous=NORMAL`, which acknowledges a commit before the WAL is synced to disk. Those commits survive a crashed process but not a crashed machine. So the ConfigMap update naming 3294 was acknowledged, Flink deleted 3293 as superseded, and the crash then took the update with it. This is the same class of failure as the empty file: the write was acknowledged before it was durable. Since 24 December, k3s runs with `_synchronous=FULL` (the `--datastore-endpoint` flag in "Kubernetes" below), so every commit is synced before Kubernetes answers. In a check, 200 ConfigMap updates caused about 400 disk flushes beyond the idle rate, roughly two per commit, and took 5 s in total. One limit remains: that sync reaches the Mac only if Kiri's virtual disk passes flushes through, so a crash of the Mac itself, rather than the VM, isn't covered by this check.

**Alerts.** Prometheus evaluates `k8s/overlays/kafka/alerts.yml`: the job not running (2 min), no checkpoint completed in 5 min, more than 2 restarts in 10 min, a consumer group's lag over 1,000 and growing for 10 min, fewer than 3 Kafka brokers (2 min), under-replicated partitions (5 min), a scrape target down, and for Mosquitto: any message dropped (at once), more than 50,000 queued for the bridges (2 min, a quarter of where it starts dropping), and no `$SYS` updates (2 min). They show on Prometheus's Alerts page (http://127.0.0.1:9094/alerts with `skaffold run -p kafka`), and Alertmanager (`alertmanager.yml`, http://127.0.0.1:9095) sends each one, and its resolution, to a Telegram chat. The bot token and chat id are the Secret `alertmanager-telegram`, committed sealed for this cluster's sealed-secrets controller (`alertmanager-telegram.sealed.yaml`). To send to another chat or cluster, reseal it: `kubectl -n sensorgrid-kafka create secret generic alertmanager-telegram --from-file=bot_token=… --from-file=chat_id=… --dry-run=client -o yaml | kubeseal --format yaml > k8s/overlays/kafka/alertmanager-telegram.sealed.yaml`. Checked on 23 December: with the JobManager scaled to 0, the job-not-running alert reached Telegram about 2 minutes later, and the resolved message followed after the job came back. The 22 December outage would have fired the first two rules within minutes. The Mosquitto rules, checked on 24 December: with both bridges scaled to 0, 295,000 telegrams queued fired `MosquittoQueueGrowing`, and 148,000 more (past 200,000 per bridge) fired `MosquittoDroppingMessages` with 44,016 dropped; both reached Alertmanager and cleared once the bridges had drained the queue. With both queues full Mosquitto used 239 MiB, so its limit went from 256 to 512 MiB: an OOM kill loses the whole queue.

**Security.** Pod Security "restricted" like the other namespaces (Kafka as uid 1000, Mosquitto 1883, Flink 9999, Garage 1000, Prometheus, Alertmanager and kafka-exporter 65534, Karapace 999, the app 1000), and default deny both ways. On top of the base's rules (`k8s/overlays/kafka/network-policy.yaml`): Kafka's 9092 only from ingest, the bridges, Flink, kafka-exporter and the schema registry, whose 8081 is open only to ingest and Flink, its 9094 only from the other brokers and the topics Job; the bridges reach only Mosquitto and Kafka; Flink's pods reach each other, Kafka, Garage's S3 port, and the API server's port 6443 for HA (no pod selector can name the API server); Garage's admin port only from its setup Job; Prometheus reaches only Flink's 9249, kafka-exporter, Mosquitto's metrics sidecar (9234) and Alertmanager; Alertmanager reaches only port 443 outside the cluster's private ranges (Telegram's API); Mosquitto's 8883 is open to gateways, and its plain listener is bound to 127.0.0.1 inside the pod, for the sidecar, which may read `$SYS` and nothing else; ingest reaches MongoDB and Kafka, and RabbitMQ's rules are gone.

**Authentication and TLS.** Everything on the Kafka path is encrypted and every client logs in as itself. One lab CA signs the certificates; `scripts/k8s-kafka-secrets.sh` makes the CA, the certificates and a random password per user, and commits them only sealed (`k8s/overlays/kafka/*.sealed.yaml`; the CA's certificate, `ca.crt`, is public and becomes the `kafka-ca` ConfigMap). Run it again to replace them all.

- **Kafka** (`kafka-server.properties`) has three listeners. Clients use 9092, TLS with a SCRAM-SHA-512 user each: `bridge` may only write `sensorgrid.telegrams`; `ingest` reads telegrams and the results and writes readings; `flink` reads readings and writes room stats and alerts; `exporter` may only describe (`kafka-users.sh` has the ACLs). Brokers talk to each other on 9094 and the controllers on 9093, both TLS with client certificates; the certificate's CN is the principal, and `kafka-broker` and `kafka-admin` are the only super users. Anything no ACL allows is denied.
- **Mosquitto** listens only on 8883 (TLS) with a password per user, and `mosquitto.acl` lets `gateway` only publish `gateways/+/telegrams` and `bridge` only read them. Mosquitto accepts any subscription and applies the read rules when it delivers, so a `gateway` subscriber gets nothing rather than an error; over MQTT 5 a refused publish returns "Not authorized" (over 3.1.1 it is dropped silently).
- **Flink's password** isn't in its Kafka properties: those are part of the job graph, which Flink keeps in Garage. They say `password="${env:KAFKA_SASL_PASSWORD}"`, and each Kafka client resolves that from its own pod's environment (`JobConfig.java`).
- docker compose and the benchmarks stay plaintext and anonymous: `KAFKA_SASL_*`, `KAFKA_TLS_CA_FILE` and the bridge's `MQTT_USERNAME`, `MQTT_PASSWORD` and `MQTT_CA_FILE` are unset there.

### Operating it

```bash
k() { kubectl --context kiri -n sensorgrid-kafka "$@"; }
# Consumer lag per partition (compose: docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 ...)
# On k3s the tools use the internal listener with the broker's certificate:
kt() { tool=$1; shift; k exec kafka-0 -- "/opt/kafka/bin/$tool.sh" --bootstrap-server kafka-0.kafka:9094 --command-config /etc/kafka/client/client.properties "$@"; }
kt kafka-consumer-groups --describe --group sensorgrid-ingest
# Topics
kt kafka-topics --describe --topic sensorgrid.telegrams
# The Flink job: state, checkpoints (and whether it restored from one), exceptions
k port-forward svc/flink-jobmanager 8084:8081 &   # then http://127.0.0.1:8084, or:
curl -s 127.0.0.1:8084/jobs/overview
curl -s 127.0.0.1:8084/jobs/<job id>/checkpoints
# Each bridge's counters
k exec mqtt-kafka-bridge-0 -- wget -qO- localhost:3000/stats
```

- **Scaling ingest:** raise the HPA's floor; Kafka rebalances the 6 partitions over the pods (more than 6 pods would sit idle).
- **Reprocessing:** the telegrams stay for 7 days. To store them again (into a fixed database, say), stop the ingest and reset the group: `kafka-consumer-groups.sh --group sensorgrid-ingest --reset-offsets --to-datetime 2026-12-21T00:00:00.000 --topic sensorgrid.telegrams --execute`. Or run a new group alongside. A new consumer of any topic (a ClickHouse loader, a second Flink job) is just a new group.
- **Changing the Flink job:** keep the operator `uid`s. A redeploy keeps the state, but it also keeps the old job: the new JobManager recovers the job graph saved in HA and resumes it from the latest checkpoint, so a change to the job's code or its Kafka settings does nothing yet. To run the new job with the old state, note the latest completed checkpoint (`GET /jobs/<id>/checkpoints`, `latest.completed`) or make a savepoint (`POST /jobs/<id>/savepoints` with `{"target-directory": "s3://flink/savepoints"}`), then restore from it as in the next item. Scale Flink to 0 after `skaffold run`, not before: the run scales it back to 1. Without a restore path the job starts from the group's committed offsets with empty state, and the open windows and open-door timers start over.
- **When the JobManager won't start** (its log says it can't retrieve checkpoint N, or "Failed to initialize high-availability completed checkpoint store"), the HA records point at something unreadable. Restore by hand: scale both Flink deployments to 0; delete the two HA ConfigMaps (`sensorgrid-flink-cluster-config-map` and `sensorgrid-flink-<job id>-config-map`, or the JobManager recovers its saved job graph and ignores any restore setting); add `execution.state-recovery.path: s3://flink/checkpoints/<job id>/chk-<N>` (the newest `chk-` with a `_metadata` object, or a savepoint) to `FLINK_PROPERTIES` in `flink-config`; scale to 1 and check for "Restoring job … from Savepoint N" in the JobManager's log; then remove the line (`skaffold run -p kafka` puts the ConfigMap back). The `--fromSavepoint` argument of `standalone-job` was not picked up here; the configuration key was.
- **Recreating the Kafka cluster** (a new `CLUSTER_ID`, as when it went from one node to three on 23 December): the topics start empty and Flink restores offsets past their end. It logs "out of range, resetting offset" and reads from the start, which is right, but until its TaskManager restarts it keeps committing the old offsets to Kafka, so the `sensorgrid-flink` group shows negative lag and the lag alert can't see it. Delete the TaskManager pod once after the first new records; the group then shows the real offsets.
- **New certificates or passwords** (`scripts/k8s-kafka-secrets.sh`, then `skaffold run -p kafka`): the Sealed Secrets controller writes the new Secrets a moment after Skaffold applies them, and a pod that started in between keeps the old ones. Restart the three brokers together (the CA changed for all of them), then Mosquitto and the bridges, and check the clients' logs for certificate errors (on 23 December Mosquitto came up with the old certificate and the bridges refused it with "certificate signature failure").
- **Upgrading Flink:** Flink, its Kafka connector and the image move together (see "Dependency updates").

### What happens when something fails

| Failure                        | What happens                                                                                                                                                                                                |
| ------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Ingest pod crashes             | Its partitions move to the other pods after the 10 s session timeout (the client's default of 60 s left ingest stalled a minute). Uncommitted telegrams are read again; MongoDB drops the copies            |
| Ingest stopped gracefully      | Stops fetching, writes and publishes the last batch, commits, leaves the group at once: no wait, no copies                                                                                                  |
| MongoDB down                   | Batches fail, the loop consumes again from the committed offset every 2 s; telegrams wait in Kafka (7 days) instead of being dead-lettered                                                                  |
| Bridge pod crashes             | The other bridge keeps forwarding; the restarted one resumes its MQTT session and gets what the broker kept for it                                                                                          |
| One Kafka broker down          | Its partitions' leadership moves to the other two, which are in sync: writes carry on (pauses under a second in the kill test), nothing acknowledged is lost. The StatefulSet restarts it and it catches up |
| Two Kafka brokers down         | Below `min.insync.replicas` and the controller quorum: writes wait (the producers retry) until one is back, then carry on. Nothing acknowledged is lost (11–13 s pauses in the kill test)                   |
| Kafka down                     | Bridge sends fail: no MQTT acks, and Mosquitto keeps the telegrams (up to `max_queued_messages` per session, in memory). Ingest and Flink wait and resume                                                   |
| Flink TaskManager crashes      | The JobManager restarts the tasks from the last checkpoint                                                                                                                                                  |
| Flink JobManager crashes (k8s) | The new one resumes the job from the latest checkpoint (Kubernetes HA)                                                                                                                                      |
| A malformed message            | Telegrams: counted as `invalid` by ingest. Readings: skipped by Flink's deserializer. Results: skipped and logged by the results consumer. None is retried forever                                          |
| Schema registry down           | Running pods carry on (schema ids are cached). A pod started meanwhile can't publish: ingest stores, doesn't commit, and publishes once the registry is back                                                |

### Checked

- **Exact counts end to end.** Locally and on k3s, the readings stored always equalled the simulator's distinct count, and for every 1-minute window, Flink's room count equalled what MongoDB holds for that room and minute (9, 30 and 12 windows in three runs). That includes runs with a `kill -9` of the ingest and the Flink TaskManager killed (job restored from checkpoint), and, on k3s, the JobManager, the ingest pod and a bridge pod force-deleted one after another while 50 telegrams/s arrived: 9,049 of 9,049 stored, the job back under the same id from checkpoint 6.
- **Failover time.** After a `kill -9`, the new ingest instance resumed after 11 s, against about a minute with the client's default session timeout.
- **Kills mid-checkpoint** (`bun scripts/flink-chaos.ts`, checkpoints on Garage). 10 rounds, each a checkpoint triggered and then, 0 to 150 ms later, pods force-deleted: the JobManager, the TaskManager, both, Garage, and the JobManager with Garage, twice each. All 10 passed: the job came back under the same id, every restart restored from a checkpoint at least as new as the last completed one (never from scratch), and the first new checkpoint completed 12 to 34 s after the kill. Killing Garage alone didn't restart the job: checkpoints failed until it was back, then resumed. Results in `docs/results/flink-chaos.jsonl`. Not tested: losing the node's power, the original failure.
- **Broker kills** (`bun scripts/kafka-chaos.ts`). 6 rounds on a fresh topic like the real ones (6 partitions, 3 replicas), each Kafka's verifiable producer sending 20,000 numbered messages at 500/s (`acks=all`, idempotent) with brokers force-deleted 10 s in: one broker (kafka-0, -1, -2) and two (0+1, 1+2, 2+0). All 6 passed: every one of the 120,000 acknowledged messages was read back, none twice. With one broker down the longest gap between acknowledgements was 81–513 ms; with two, writes stopped for 11–13 s and resumed when one came back, with no errors. All three were back in sync 32 s after the kill. The same 6 rounds again once the brokers talked over TLS (the producer on the admin listener with its certificate) all passed too: one broker down, 71–1,179 ms; two, 13–25 s; back in sync after 33 s. Results in `docs/results/kafka-chaos.jsonl`. Not tested: the node itself failing, which takes all three (they share it).
- **Authentication and TLS** (k3s, 23 December). Every client connected over TLS as its own user: the bridge, ingest, Flink (`security.protocol = SASL_SSL`, its password resolved from the pod's environment) and kafka-exporter to Kafka, the bridge to Mosquitto on 8883. Refused on Kafka: a plaintext client, a wrong password, and the `bridge` user reading or writing `sensorgrid.readings` (`TopicAuthorizationException`); a pod the network policy doesn't admit to 9094 couldn't connect at all. Refused on Mosquitto: an anonymous client, a wrong password, a client that doesn't trust the lab CA, and `gateway` publishing outside its topic. A `gateway` subscriber received none of the telegrams of a 60-second simulator run at 50/s over mqtts, which stored 2,405 readings; all consumer groups were back at lag 0 within a minute.
- **The schema registry** (k3s, 23 December). Switched the running deployment from JSON to Avro: Flink restored from checkpoint 2812 with the new job graph, a 60-second simulator run stored 2,219 readings, and Flink's room stats and alerts reached MongoDB through Avro (both sides registered their subjects, version 1 each; the newer records on the topics are no longer JSON). As `ingest`, the registry refused a reading schema with a new required field (409, "Incompatibilities: battery"), a write to Flink's subject, no credentials and a wrong password. With the registry scaled to 0 and ingest restarted, ingest stored 1,471 readings but kept 1,955 telegrams uncommitted; a minute after the registry was back every group was at lag 0, MongoDB had no extra copies, and Flink had written the windows. CI runs the Kafka e2e test twice, in JSON and in Avro against Karapace.
- **Dedupe in memory instead of the MongoDB key** (exercise 7; k3s, 23 December). The bridge keys telegrams by EURID, so all copies of a device's telegrams reach one ingest pod, and `INGEST_DEDUPE=memory` looked as if it could replace `key`. Five 60-second simulator runs at 50 readings/s, each reading published by three gateways (`SIM_COPIES=3`). "Extra copies" are readings stored more than once with the same device, time and values:

  | `INGEST_DEDUPE` | Ingest pods                     | Stored | Extra copies | Simulator's count for the mode |
  | --------------- | ------------------------------- | ------ | ------------ | ------------------------------ |
  | `memory`        | 1                               | 1,807  | 92           | 1,704                          |
  | `memory`        | 3                               | 1,870  | 124          | 1,741                          |
  | `memory`        | 3, scaled to 4 and back mid-run | 1,793  | 90           | 1,693                          |
  | `memory`        | 3, one `kill -9`ed mid-run      | 1,876  | 104          | 1,765                          |
  | `key`           | 3, one `kill -9`ed mid-run      | 2,187  | 0            | 2,187                          |

  What happens to the window during a rebalance: the partitions move and their devices' windows stay behind on the old pod, so the new owner starts empty. Only a copy that lands on the other side of the handoff from its twin gets through, though. The client waits for every telegram it has read from a revoked partition and commits them before handing it over, and copies of one telegram sit next to each other in the partition. The rebalances and the kill added nothing measurable, and no reading was stored twice from the same gateway (a redelivery) in any run.

  Memory mode leaks for another reason: the order copies arrive in. The two bridges share an MQTT subscription, so one device's copies reach Kafka interleaved (R1 from gw-1, R2 from gw-1, R1 from gw-2), and a window that keeps only each device's last payload stores the late R1. That let 5–7% copies through on a single pod. A window holding every payload of the last 2 seconds would catch those, but it would also drop a genuine A, B, A within the window, and it would change what bench section 6 measured. So the k3s overlay stays on `key`. These runs also found a bug, now fixed: in memory mode a batch that failed to insert stayed in the window, so its redelivered telegrams were dropped as repeats, committed and lost.

- **The alert.** `bun scripts/flink-chaos.ts alert` scales the JobManager to zero: `FlinkJobNotRunning` fired after 142 s (its 2 minutes plus scrape and evaluation intervals) and cleared once the job was back.
- **Benchmarks:** below.
- **Tests.** `bun run test:e2e:kafka` against a real broker (telegrams in, readings stored and published with one shared id, results stored and served, tenant isolation), unit tests for the parsing and keys, and the Flink tests; CI runs all of them with a Kafka service container.

### Benchmarks

`scripts/bench-kafka.ts` (raw results in `docs/results/kafka.jsonl`; the method and the reasoning are in [docs/kafka-flink-writeup.md](docs/kafka-flink-writeup.md), section 7). Not part of `bench/`: it runs on any OS and measures the MQTT drain again beside the Kafka one, on the same machine, with `bench/`'s data. Measured on one machine in my home lab (Apple M6, 12 cores; Docker in a VM with 8 CPUs and 10 GiB), so compare rows with each other, not with the published numbers (the MQTT drain below is 24,600/s on the machine those used).

```bash
docker compose --profile kafka up -d kafka && bun run build
bun scripts/bench-kafka.ts drain --source kafka [--publish 1] [--consumers 3] [--devices 1000]
bun scripts/bench-kafka.ts drain --source mqtt
bun scripts/bench-kafka.ts latency --rate 3000 --flush-ms 100 [--mqtt-url mqtt://127.0.0.1:1890]
```

**Backlog drain:** 200,000 telegrams queued while the ingest is stopped, then one or more ingest processes start; first telegram received to last batch written, every reading checked in MongoDB.

| Setup (1,000 devices unless noted)             | Telegrams/s (runs)          | Readings per MongoDB commit |
| ---------------------------------------------- | --------------------------- | --------------------------: |
| MQTT (Mosquitto)                               | 77,730 / 83,056 / 83,717    |                        8–10 |
| Kafka (10 batches in flight, the default)      | 103,146 / 106,213 / 111,794 |                           9 |
| Kafka, also publishing the readings for Flink  | 78,895 / 84,104 / 93,765    |                           9 |
| Kafka, 2 batches in flight (the first default) | 37,545 / 37,821 / 39,952    |                           2 |
| Kafka, 40 devices                              | 175,747 / 176,211           |                          49 |
| MQTT, 40 devices                               | 69,132 / 79,051             |                        8–10 |
| Kafka + publishing, 3 ingest processes         | 111,359 / 123,077           |                          10 |

The number of telegrams allowed to wait for their batch (`KAFKA_IN_FLIGHT`) caps how big the next batch grows while one is written, and the batch decides how many readings MongoDB commits per device bucket: 2 batches starved it. Three processes split the partitions evenly but used about 0.55 cores each: the one MongoDB is the shared limit.

**End-to-end latency:** MQTT publish to the reading's record on `sensorgrid.readings` (written after the MongoDB insert), 30 s at a steady rate, every telegram seen.

| Rate     | Ingest flush | Broker in flight per client | p50      | p99      |
| -------- | ------------ | --------------------------- | -------- | -------- |
| 200/s    | 1 s          | 20 (compose)                | 555 ms   | 1,048 ms |
| 200/s    | 100 ms       | 20                          | 79 ms    | 135 ms   |
| 1,000/s  | 1 s          | 20                          | 323 ms   | 587 ms   |
| 1,000/s  | 100 ms       | 20                          | 84 ms    | 159 ms   |
| 3,000/s  | 100 ms       | 20                          | 1,350 ms | 3,525 ms |
| 3,000/s  | 100 ms       | 1,000 (the k8s config)      | 98 ms    | 154 ms   |
| 10,000/s | 100 ms       | 1,000                       | 66 ms    | 221 ms   |

At low rates a reading waits for the flush window. At 3,000/s the bridge, which holds each MQTT ack until Kafka has the telegram, ran out of the compose broker's 20 in-flight messages and a queue built up in Mosquitto; with the Kubernetes overlay's 1,000 it kept up, and one bridge carried 10,000/s.

The drain benchmark also found a bug: with publishing on, batches of thousands of telegrams came mostly from one partition's devices, and keyed the same way their readings all went to one readings partition, a record batch over Kafka's 1 MB limit, refused on every redelivery. The publisher now sends at most 512 KB per request (write-up, section 7.2).

**Without Mosquitto and the bridge.** [mqtt-kafka-ingress](https://github.com/dzulfikar08/mqtt-kafka-ingress), a separate Rust project, takes the gateways' MQTT itself and acknowledges each publish once Kafka has it, writing the same records as the bridge, on the same partitions (both use Kafka's Java partitioner, murmur2 with the sign bit cleared; the bridge used to keep the sign bit, which put 479 of the 1,000 lab devices elsewhere). `latency --ingress <binary>` runs the test above with it instead, and also measures publish → telegram readable in Kafka (the front door alone). Against Mosquitto with 1,000 in flight plus the bridge, both stayed at single-digit millisecond medians up to 40,000/s; the ingress used 0.07 to 0.11 cores, the bridge and Mosquitto 0.13 to 0.15 at 3,000/s and 0.48 to 0.69 at 40,000/s. Its README has the table.

### Kafka or RabbitMQ for this

A queue forgets a telegram once it's acked. A log keeps it for a week, so a new consumer group (Flink, a ClickHouse loader, a fix replaying last Tuesday) reads the same history on its own, and one device's telegrams stay in order on one partition. The price: more to run (Kafka, a bridge, Flink's JobManager and TaskManager), parallelism capped by the partition count, no per-message retry or dead-letter queue (a failure stops the partition until it's fixed), and no MQTT built in.

### Not done here

- Three Kafka brokers, but on one node, each also a controller: a broker crash or a lost broker volume is covered, the machine isn't. Production: brokers spread over nodes or zones (pod anti-affinity), and often dedicated controllers.
- Certificates from a lab CA, rotated by rerunning a script, not by cert-manager; SCRAM passwords that never expire. Gateways log in with one shared user, not one each.
- One TaskManager, one Garage node (no replicas: losing its disk loses the checkpoints), and in compose, checkpoints on a local volume and no HA. Production: a replicated object store and the Flink Kubernetes Operator.
- One schema registry replica (Karapace can elect a primary among several), no schema for the telegrams (they are the gateways' JSON as published), and compose runs without the registry by default.
- Alerts go to one Telegram chat, with no on-call rotation or escalation, and Alertmanager runs as one replica. Prometheus keeps 3 days in an `emptyDir`.

## Kubernetes

`k8s/` runs the RabbitMQ path on a single-node cluster, made for the k3s that ships with Kiri (`kiri k8s start`). It's kustomize: one base and two environments.

k3s's own datastore must sync each commit, or a VM crash can undo Kubernetes writes that were already acknowledged (see "It happened again, one layer up"). Set this once before the cluster starts; Kiri keeps it:

```
kiri k8s set --k3s-arg '--datastore-endpoint=sqlite:///var/lib/rancher/k3s/server/db/state.db?_journal_mode=WAL&_busy_timeout=30000&_synchronous=FULL&_txlock=immediate&_stmt_cache_size=20&cache=shared'
```

These are kine's default parameters with `NORMAL` changed to `FULL`, and the path is k3s's default, so an existing cluster keeps its state.

```
k8s/base/                  the workloads (below), PDBs, network policies, backups, MongoDB's init script
k8s/overlays/dev/          namespace sensorgrid-dev, plain lab secrets; deployed by Skaffold
k8s/overlays/prod/         namespace sensorgrid, sealed secrets, image from GHCR; deployed by Argo CD
k8s/overlays/kafka/        namespace sensorgrid-kafka: the Kafka and Flink path instead of RabbitMQ; Skaffold profile kafka
k8s/components/monitoring/ Prometheus, Alertmanager and kube-state-metrics, alerts to Telegram; included by prod
k8s/components/shake/      the shake game and its Cloudflare Tunnel connector; included by prod
k8s/platform/sealed-secrets/   the Sealed Secrets controller (pinned release)
k8s/argocd/install/        Argo CD itself (pinned release)
k8s/argocd/apps/           what Argo CD deploys: itself, Sealed Secrets, sensorgrid (two AppProjects)
```

| What                | Kind                                   | Notes                                                                                                                                |
| ------------------- | -------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| `mongo`             | StatefulSet (1), headless Service, PVC | auth on; `mongo-init.js` creates the app's user with `readWrite` on `sensorgrid` only; version and digest pinned                     |
| `rabbitmq`          | StatefulSet (1), Service, PVC          | AMQP 5672, MQTT 1883, UI 15672; config and plugins from `infra/rabbitmq/` (one copy for compose and k8s)                             |
| `sensorgrid-api`    | Deployment (2), Service :3000          | HTTP only: no `MQTT_URL`, so no ingest                                                                                               |
| `sensorgrid-ingest` | Deployment (2 to 4, HPA on CPU)        | `INGEST_SOURCE=amqp`, competing consumers; `INGEST_DEDUPE=key`, because one device's copies land on different pods                   |
| `mongo-backup`      | CronJob, PVC                           | nightly `mongodump` of `sensorgrid`, newest 7 kept (see "Backups")                                                                   |
| Secrets             | per overlay                            | `sensorgrid-env` (`ADMIN_TOKEN`, `MONGODB_URI`, `AMQP_URL`), `mongo-credentials`, `rabbitmq-definitions`; prod also `rabbitmq-users` |
| Network policies    | NetworkPolicy                          | denied both ways by default; see "Security"                                                                                          |
| Disruption budgets  | PodDisruptionBudget                    | a drain keeps one API and one ingest pod running                                                                                     |

Both app Deployments use the same image (`Dockerfile`: Bun 1.5 alpine, production dependencies only, non-root, read-only root filesystem, amd64 and arm64). Their probes: startup and readiness on `/ready` (MongoDB answers, indexes built), liveness on `/health`. On a pod stop, SIGTERM runs Nest's shutdown hooks, so the last batch is written and acked well within the 30 s grace period.

### Security

What a deployment gets, beyond the app's own checks (tenant isolation, validation, hashed API keys):

- **API.** Strict security headers (a `default-src 'none'` CSP for JSON, a looser one for `/docs`), no `x-powered-by`, `Cache-Control: no-store`, JSON bodies up to 16 KB. Rate limit 600 requests a minute per client IP and pod, counted before the key check, so guessing keys is slow too; `429` has `Retry-After`. An `x-request-id` on every response, logged with each request as JSON. Tenant keys can be rotated (`POST /tenants/<id>/api-key`). The admin token must be 32+ characters, or the pod won't start.
- **Pods.** Every namespace enforces Pod Security "restricted": every container runs as a non-root user with no Linux capabilities, no privilege escalation and the runtime's seccomp profile; the app's root filesystem is read-only. No pod gets a service account token, except Flink's in `sensorgrid-kafka`, whose role can only manage ConfigMaps in that namespace (Kubernetes HA).
- **Network.** Default deny in both directions. Every pod may resolve names; beyond that the API reaches only MongoDB, ingest pods only MongoDB and RabbitMQ's AMQP port, the backup job only MongoDB. Nothing can call out to the internet or the Kubernetes API. Coming in: the API on 3000 and MQTT on 1883 from anywhere, MongoDB only from the app and the backup job, AMQP only from ingest pods. Checked from the pods: allowed connections open; the rest, including `1.1.1.1:443` and `kubernetes.default`, are refused.
- **Data stores.** MongoDB with auth; the app's user has `readWrite` on its own database only. RabbitMQ users split by role (see "RabbitMQ ingest"), no anonymous logins. Production passwords are random and sealed.
- **Supply chain.** Base images pinned by digest. CI scans the image with Grype and fails on high or critical vulnerabilities that have a fix, runs `bun audit` and a gitleaks scan of the whole history, and pins every action to a commit SHA. The release is signed with cosign (keyless, GitHub's OIDC identity) and the deploy commit pins the image by digest; Argo CD only deploys commits that passed CI, so production runs exactly the image that was scanned and signed. Dependabot opens weekly update PRs (see "Dependency updates").

Checking an image's signature:

```bash
cosign verify ghcr.io/dzulfikar08/nestjs-mongodb-sensor-lab@<digest> \
  --certificate-identity-regexp '^https://github.com/dzulfikar08/nestjs-mongodb-sensor-lab/\.github/workflows/ci\.yml@refs/heads/main$' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

Not done: TLS (MQTT from gateways and the API both travel in clear; a real deployment terminates TLS at an Ingress and on RabbitMQ's MQTTS port), a rate limit shared across pods (it would need Redis), and admission checking of signatures (Kyverno or Sigstore's policy controller would refuse unsigned images).

### Backups

`mongo-backup` dumps the `sensorgrid` database every night at 02:17 UTC to its own volume (gzip archive, newest 7 kept). That covers deleted or corrupted data, not a lost node: the volume is on the same disk, so copy archives off it. Run one now, then copy it out and restore:

```bash
k() { kubectl --context kiri -n sensorgrid "$@"; }
k create job --from=cronjob/mongo-backup backup-now && k wait --for=condition=complete job/backup-now
k logs job/backup-now | tail -3                     # the archive's name
# Copy out: a pod that mounts the volume while no job runs
k run backup-shell --image=busybox --restart=Never --overrides='{"spec":{"securityContext":{"runAsNonRoot":true,"runAsUser":999,"seccompProfile":{"type":"RuntimeDefault"}},"containers":[{"name":"b","image":"busybox","command":["sleep","600"],"securityContext":{"allowPrivilegeEscalation":false,"capabilities":{"drop":["ALL"]}},"volumeMounts":[{"name":"b","mountPath":"/backup"}]}],"volumes":[{"name":"b","persistentVolumeClaim":{"claimName":"mongo-backup"}}]}}'
k cp backup-shell:/backup/sensorgrid-<time>.archive.gz ./sensorgrid.archive.gz && k delete pod backup-shell
# Restore (replaces the collections in the archive):
k exec -i mongo-0 -- sh -c 'mongorestore -u "$MONGO_INITDB_ROOT_USERNAME" -p "$MONGO_INITDB_ROOT_PASSWORD" \
  --authenticationDatabase admin --archive --gzip --drop' < sensorgrid.archive.gz
```

### Dev: Skaffold

k3s in Kiri has its own containerd, apart from Docker's image store, and no registry. `skaffold.yaml` builds with Docker and imports into k3s (`scripts/k8s-dev-image.sh`), tagging each build by a hash of its inputs, so pods always run what was just built.

```bash
export PATH="$PATH:$HOME/.kiri/bin"
skaffold dev        # build, deploy to sensorgrid-dev, port-forward, tail logs; rebuilds on every save
skaffold run        # the same once; `skaffold delete` removes it

# Port-forwards from skaffold.yaml (chosen to not clash with docker compose):
SEED_API_URL=http://127.0.0.1:3003 SEED_ADMIN_TOKEN=dev-admin-token-for-the-k8s-lab-only bun run demo:seed   # overwrites .demo.json
SIM_MQTT_URL=mqtt://gateway:gateway@127.0.0.1:1888 bun run demo:sim 100 60
```

The Kafka and Flink path has its own profile and namespace, `sensorgrid-kafka` (it also builds the Flink image). `DEMO_FILE` keeps each environment's tenant key in its own file:

```bash
skaffold run -p kafka       # `skaffold delete -p kafka` removes it (about 3 GB of memory)
kubectl --context kiri -n sensorgrid-kafka port-forward svc/sensorgrid-api 3004:3000 &
kubectl --context kiri -n sensorgrid-kafka port-forward svc/mosquitto 1889:8883 &   # MQTT over TLS
kubectl --context kiri -n sensorgrid-kafka port-forward svc/flink-jobmanager 8084:8081 &   # Flink UI
SEED_API_URL=http://127.0.0.1:3004 SEED_ADMIN_TOKEN=kafka-admin-token-for-the-k8s-lab-only DEMO_FILE=.demo.kafka-k8s.json bun run demo:seed
# The gateway user's password and the lab CA (README "Authentication and TLS"):
GW=$(kubectl --context kiri -n sensorgrid-kafka get secret mosquitto-users -o jsonpath='{.data.gateway}' | base64 -d)
SIM_MQTT_URL=mqtts://gateway:$GW@localhost:1889 SIM_MQTT_CA=k8s/overlays/kafka/ca.crt DEMO_FILE=.demo.kafka-k8s.json bun run demo:sim 50
```

### Production: GitHub Actions, GHCR and Argo CD

A deploy is a commit. On every push to `main` that passes CI, the `release` job builds the image for amd64 and arm64, pushes `ghcr.io/dzulfikar08/nestjs-mongodb-sensor-lab:<commit>` (with provenance and an SBOM), signs it with cosign, and moves the `deploy` branch to that commit, with the tag and the image's digest set in `k8s/overlays/prod/kustomization.yaml` (`deploy: sensorgrid <sha>`). Argo CD watches `deploy`, not `main` (it polls every 3 minutes), for all three apps: a commit on `main`, manifests included, reaches the cluster only after lint, tests, the image scan and the manifest validation passed on it. A run that finishes after a newer one doesn't move `deploy` back.

Each deploy commit is a merge of the previous deploy and the tested `main` commit, so `deploy` only moves forward and `git log --first-parent origin/deploy` lists the deploys. To roll back, `git revert` the bad commit on `main`; CI deploys the revert. CI never commits to `main`, so the image values there lag behind; `git show origin/deploy:k8s/overlays/prod/kustomization.yaml` shows what runs. In an emergency (CI down), push a commit to `deploy` by hand; the next green build of `main` replaces it.

Argo CD keeps the cluster equal to git (`selfHeal`): a `kubectl edit` or `kubectl scale` in `sensorgrid` is undone within minutes. Change git instead.

Bootstrap, once per cluster:

```bash
kubectl --context kiri create namespace argocd
kubectl --context kiri apply -k k8s/argocd/install --server-side
kubectl --context kiri -n argocd rollout status deploy/argocd-server
kubectl --context kiri apply -k k8s/argocd/apps     # Argo CD now manages itself, Sealed Secrets and sensorgrid

# The UI (user admin, first password below):
kubectl --context kiri -n argocd port-forward svc/argocd-server 8443:443        # https://127.0.0.1:8443
kubectl --context kiri -n argocd get secret argocd-initial-admin-secret -o jsonpath='{.data.password}' | base64 -d
```

Secrets are SealedSecrets in `k8s/overlays/prod/secrets/`: encrypted with the cluster's public key, so they are safe in a public repo, and only the controller in that cluster can decrypt them. Production passwords are random and nobody needs to know them; to read one, ask the cluster:

```bash
kubectl --context kiri -n sensorgrid get secret sensorgrid-env -o jsonpath='{.data.ADMIN_TOKEN}' | base64 -d
kubectl --context kiri -n sensorgrid get secret rabbitmq-users -o jsonpath='{.data.GATEWAY_PASSWORD}' | base64 -d   # or ADMIN_PASSWORD
```

For example, to seed production through a port-forward (`kubectl --context kiri -n sensorgrid port-forward svc/sensorgrid-api 3002:3000`):

```bash
SEED_API_URL=http://127.0.0.1:3002 \
SEED_ADMIN_TOKEN=$(kubectl --context kiri -n sensorgrid get secret sensorgrid-env -o jsonpath='{.data.ADMIN_TOKEN}' | base64 -d) \
bun run demo:seed
```

To change a secret, make a plain Secret with `--dry-run=client -o yaml`, pipe it through `kubeseal --context kiri --format yaml --namespace sensorgrid`, commit the output, then restart the pods that read it (Secrets aren't hashed into the pod spec, so a change doesn't roll them). For `rabbitmq-definitions`, bump `sensorgrid/definitions-revision` in the prod overlay in the same commit: RabbitMQ reads its definitions only at start, and Argo CD then rolls its pod. MongoDB's passwords are set when its volume is first created; changing them later also needs `db.changeUserPassword` in MongoDB.

Back up the controller's private key, outside git: without it a rebuilt cluster can't decrypt anything in `secrets/`.

**Alerts.** Production has its own Prometheus, Alertmanager and kube-state-metrics (`k8s/components/monitoring`, included by the prod overlay), and sends to the same Telegram chat as the Kafka path; each message carries `namespace="sensorgrid"`. Prometheus reads RabbitMQ's `rabbitmq_prometheus` plugin (queue depth, consumers, acks, dead letters) and kube-state-metrics (ready replicas, restarts, OOM kills, the backup CronJob). kube-state-metrics has a Role for this namespace only, because Argo CD's project allows no cluster-wide objects. The rules (`alerts.yml`):

| Alert                                                         | When                                                                                                                                                             |
| ------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `IngestNotStoring` (critical)                                 | telegrams waiting and none acked for 10 min. The ingest acks only what it stored, so this means MongoDB is down or refusing writes, or every ingest pod is stuck |
| `IngestNoConsumers` (critical)                                | no consumer on `sensorgrid.telegrams` for 2 min                                                                                                                  |
| `MongoDown`, `RabbitMQDown`, `WorkloadUnavailable` (critical) | MongoDB or RabbitMQ not ready, or the API or ingest with no available pod, for 2 min                                                                             |
| `ContainerOOMKilled` (critical)                               | any container killed at its memory limit, as MongoDB was at 20,000 telegrams/s in the load test                                                                  |
| `ContainerRestarting`                                         | more than 2 restarts in 15 min                                                                                                                                   |
| `TelegramBacklog`                                             | over 10,000 telegrams ready for 5 min (under 1,000 at 5,000/s in the load test)                                                                                  |
| `TelegramsDeadLettered`                                       | anything in `sensorgrid.telegrams.dead`; repeats every 4 hours until it's moved back                                                                             |
| `BackupMissing`                                               | no successful `mongo-backup` run in 26 hours                                                                                                                     |
| `MonitoringTargetDown`                                        | a scrape target down for 5 min                                                                                                                                   |
| `ShakeCannotPublish`                                          | the shake game not connected to RabbitMQ for 2 min: players' readings are dropped                                                                                |
| `ShakeFull`                                                   | every shake device taken for 10 min: new visitors are turned away (the cap working, and a sign the post is spreading)                                            |

The pages: `kubectl --context kiri -n sensorgrid port-forward svc/prometheus 9090` (Alerts) and `svc/alertmanager 9093`. Checked on 24 December, on `sensorgrid-dev` before production:

- With the ingest scaled to 0, `IngestNoConsumers` and `WorkloadUnavailable` fired after about 2 minutes. 5 telegrams published then fired `IngestNotStoring` about 10 minutes after they arrived.
- A pod that ran past its 16 MiB limit fired `ContainerOOMKilled`.
- Everything reached Telegram (no failed notifications) and resolved once the ingest was back.

Not covered: disk space on the volumes (that needs the kubelet's metrics, which would need cluster-wide read access), and Prometheus or Alertmanager themselves going down, since nothing watches them.

```bash
kubectl --context kiri -n kube-system get secret -l sealedsecrets.bitnami.com/sealed-secrets-key -o yaml > sealed-secrets-key.yaml
```

### Shake game

The one part of the lab open to the internet: a page where a phone becomes a sensor for a 20-second round. The page reads the phone's acceleration and sends its mean and peak every 100 ms; `src/shake.ts` (its own process, `dist/shake.js`) turns each into a telegram of profile `A5-3F-7F` from a pooled device and publishes it to RabbitMQ as gateway `shake`, so it takes the production path: quorum queue, ingest, MongoDB. The page shows which of its readings MongoDB has, read from the devices' `lastValues` (a counter in each telegram), which the ingest sets only after a batch is stored. Its purpose is real traffic: phones on mobile networks that drop, pause in the background and arrive in bursts, which the simulator never produces.

```
phone ──https──▶ Cloudflare ◀──dials out── shake-tunnel (cloudflared) ──▶ shake:8080
                                                                           │ MQTT, user "shake"
                                                    API (its devices) ◀────┤
                                                                           ▼
                                                      RabbitMQ ─▶ ingest ─▶ MongoDB
```

Nothing listens on the Mac, the VM or the home network for it: the connector makes outbound connections to Cloudflare, which brings visitors back through them. What a visitor can reach is the game process, and the game process is built to have nothing worth taking:

- **Four fixed responses.** The page, its script and style, the WebSocket, and `/health`; anything else is 404, any method but GET 405. A Content-Security-Policy allows no inline script and nothing from other sites, and everything the server sends is put on the page with `textContent`.
- **No secrets that open anything else.** It has no MongoDB password and no Kubernetes token (`automountServiceAccountToken: false`). Its RabbitMQ user may publish to `gateways/shake/telegrams` and nothing else, so even a takeover of the process could not fake another gateway's sensors or read a queue. Its API key is the game tenant's: that tenant's devices, nobody else's.
- **The network says the same.** `k8s/components/shake/network-policy.yaml`: only the connector reaches the game, and the game reaches RabbitMQ's MQTT port and the API, nothing else: not MongoDB, not the Kubernetes API, not the VM's host (the Mac) or the LAN. The connector may reach the game and public addresses on Cloudflare's ports (7844, 443), private ranges excepted. Both pods run as non-root with a read-only root filesystem and no capabilities (Pod Security "restricted").
- **Nothing a player types is shown.** Each message is two numbers, clamped to the profile's range. Names are generated (`Brave Gecko 42`).

Every resource has a cap, so a post that spreads costs a bounded amount:

| Limit                               | Default                             | Why                                                                             |
| ----------------------------------- | ----------------------------------- | ------------------------------------------------------------------------------- |
| Phones at once (`SHAKE_DEVICES`)    | 300, the pool                       | with 10 telegrams/s each, at most 3,000/s: the load test ran 20,000/s           |
| Telegrams per phone (`SHAKE_HZ`)    | 10/s (token bucket, bursts of 30)   | more than 100 over the limit in a round and the socket is closed (1008)         |
| Connections per IP (`SHAKE_PER_IP`) | 4 (Cloudflare's `CF-Connecting-IP`) | the connector is the only way in, so the header can't be forged past Cloudflare |
| Watchers (`SHAKE_MAX_WATCHERS`)     | 2,000                               | each gets one update a second                                                   |
| Message size                        | 64 bytes                            | a reading is under 16                                                           |
| Round (`SHAKE_ROUND_MS`)            | 20 s; idle 5 s                      | frees the device; the one-byte counter must not wrap within a round             |
| Awaiting RabbitMQ                   | 5,000 telegrams                     | past that, new ones are dropped and counted instead of filling memory           |

The WebSocket refuses other origins (`SHAKE_ORIGIN`). A full pool tells the visitor to watch and try again. One replica only: the pool and the leaderboard live in the process. Prometheus scrapes `shake:9091` (not forwarded by the tunnel): players, telegrams published and confirmed, drops and refusals by reason; `ShakeCannotPublish` and `ShakeFull` above alert on it.

**Set up once.** Commission the pool (300 devices, `FFFE0000` to `FFFE012B`, tenant "Shake game") through the API and seal the tenant's key straight into the Secret, without writing it to disk:

```bash
kubectl --context kiri -n sensorgrid port-forward svc/sensorgrid-api 3300:3000 &
SEED_API_URL=http://127.0.0.1:3300 SEED_ADMIN_TOKEN=… bun scripts/shake-setup.ts \
  | kubectl create secret generic shake -n sensorgrid --from-file=SHAKE_API_KEY=/dev/stdin --dry-run=client -o json \
  | kubeseal --context kiri --format yaml -n sensorgrid --merge-into k8s/overlays/prod/secrets/shake.yaml
```

The tunnel: `cloudflared tunnel create sensorgrid-shake`, then seal its credentials file as the Secret `shake-tunnel` (key `credentials.json`), put its id in `k8s/components/shake/tunnel.yml`, and point the hostname at it (a proxied CNAME to `<tunnel id>.cfargotunnel.com`). The routes live in `tunnel.yml`, in git: everything that reaches the tunnel goes to the game.

**Turning it off.** At once: delete the hostname's DNS record in Cloudflare. For good: set the two Deployments to `replicas: 0` in git (Argo CD's `selfHeal` undoes a `kubectl scale` within minutes).

**The data.** Readings go into production's `readings` like any tenant's and expire with them after 30 days. To remove them sooner: `db.readings.deleteMany({ 'meta.tenantId': <the tenant's _id> })`.

**Checked on 25 December**, locally against the compose RabbitMQ and MongoDB with the ingest on `amqp`: 300 bots at 10 Hz played whole rounds, 59,400 telegrams published and 59,400 confirmed, none dropped; the game process used 5 to 10% of a core and 50 to 75 MB. Each bot's last reading (#198 of 198) was found in MongoDB within about 2 s, the poll interval. A bot sending 200 messages a second was cut off with 1008 after 101 drops; a fifth and sixth connection from one IP were refused; with 25 bots and 20 devices, 20 played and 5 were told the game was full; a foreign `Origin` got no WebSocket, a 200-byte message closed the socket with 1009, and a player that sent nothing was dropped after 5 s.

**In production, the same day.** The network policies, from inside each pod: the game reached the API and RabbitMQ's MQTT port, and was refused by MongoDB, RabbitMQ's AMQP and management ports, the Kubernetes API, the Mac (192.168.64.1), the LAN, the internet, Prometheus and the dev namespace; the connector reached the game's port 8080 and public addresses on 443, and was refused by the game's metrics port and everything internal. Five bots through a port-forward played rounds into production's MongoDB, each reading there about 1 s after it was sent. Two things they found:

- **"Last seen" went backwards.** The page counted a phone's stored readings, and the count sometimes dropped by 2 to 4 at the end of a round. Ingest pods write batches in parallel, and `recordLastSeen` overwrote a device's last-seen time and values whatever their age, so a pod finishing an older batch after another pod stored a newer one moved every affected device back in time. Every real sensor's "current state" had the same flaw; a sensor that sends every few minutes just never showed it. It now updates only forward (`lastSeenFilter` in `src/devices/devices.service.ts`, and an e2e test).
- **The rate limit dropped honest readings.** Through the port-forward, messages arrived in clumps and the token bucket (bursts of 1 s) dropped 90 of 1,000; a mobile network clumps the same way. Bursts are now 3 s.

### Dependency updates

Dependabot (`.github/dependabot.yml`) opens one grouped PR a week per ecosystem: Bun packages, GitHub Actions (pinned by SHA, so it bumps the SHA and the version comment), the app's base image, and the Flink job's other Maven dependencies and build image. Each PR runs the full CI. Merging one to `main` deploys it like any other commit, once CI passes on `main` too.

PR CI doesn't run the release job, so an update that only affects releasing (`actions/checkout`'s stored credentials, the build or signing actions) is first exercised by the release run after the merge. If that fails, `deploy` doesn't move and production keeps the image it has.

Left out on purpose, and upgraded by hand:

- **Flink, its Kafka connector and the Flink image move together.** The connector is built per Flink version (`5.1.0-2.3` is for Flink 2.3), and the jar has to run on the Flink it was compiled against. Dependabot bumped `flink.version` alone (PR #3) and would have built a 2.4 job for a 2.3 image. To upgrade: `flink.version` and `flink.kafka.version` in `flink/pom.xml`, `FLINK_IMAGE` in `flink/Dockerfile`, then `mvn verify` and a run against Kafka (`docker compose --profile kafka up -d --build`). Keep the operator `uid`s, so a savepoint still restores.
- **JUnit stays on the version `flink-test-utils` brings** (5.11.x). Its vintage engine has to match JUnit's platform, and JUnit 6 fails the tests with "conflicting versions".

Major versions that did go through Dependabot, with what was checked: `actions/checkout` 5 to 7 (credentials now in a separate file; v7 refuses fork checkouts in `pull_request_target`, unused here), TypeScript 6 to 7 and `@types/node` 24 to 26 (lint, type check, tests, build). `@types/node` is ahead of the Node 24 the benchmarks need, so a Node 26-only API would type-check; the app itself runs on Bun.

### Checks

Scale the ingest by raising the HPA's floor (`kubectl scale` would be undone by the HPA); in production, through git. In dev: `kubectl --context kiri -n sensorgrid-dev patch hpa sensorgrid-ingest -p '{"spec":{"minReplicas":3}}'`. Each pod shows up as a consumer of `sensorgrid.telegrams` in the RabbitMQ UI.

Checked on Kiri's k3s v1.37: the simulator's distinct readings and the readings stored matched exactly with an ingest pod deleted mid-stream (3,131 of 3,131) and with two forced deletes (`--grace-period=0 --force`: 2,063 and 2,059). The simulator prints the count to compare against, because `INGEST_DEDUPE=key` keeps one reading per device, second and payload. At the simulator's rate that drops many genuine readings too. Real sensors send every few minutes, not several times a second.

Still a single-node lab, on purpose:

- No TLS anywhere, and no Ingress: k3s in Kiri runs without Traefik, so access is `kubectl port-forward`. With an Ingress in front, set `TRUST_PROXY_HOPS=1` so the rate limit sees client IPs.
- One MongoDB node (no replica set; backups on the same disk) and one RabbitMQ node (a quorum queue wants three). A real cluster would use Atlas or the MongoDB operator, and the RabbitMQ Cluster Operator.
- Argo CD polls GitHub, because a webhook can't reach a home-lab cluster behind NAT.
- `INGEST_DEDUPE=key` is not atomic with the insert, so a crash between the two loses those readings on redelivery (see `ReadingsWriter.claimKeys`).

## The domain in two minutes

- **EURID:** a sensor's 32-bit radio ID, 8 hex digits, printed on the device. It identifies the device in every telegram.
- **Equipment profile (EEP):** how to read a telegram's data bytes. `A5-09-04` is CO2, humidity and temperature. This lab has five, in `src/profiles/eep.ts` (one, `A5-3F-7F`, is the shake game's phones). Check the scaling against the public profile specification before trusting it.
- **Telegram types (RORG):** `A5` = 4BS (4 data bytes), `D5` = 1BS (1 byte). Bit 3 of the last byte is the LRN bit: 0 means a teach-in (pairing) telegram, not data.
- **Commissioning:** a tenant registers a EURID and its profile. Telegrams from unregistered radios are counted, listed for the operator ("Discovered radios") and dropped.
- **Several gateways** usually hear one telegram, so the same reading arrives more than once.

## Where each NestJS idea lives

| Idea                                                                                                                   | Where                                                                                                                               |
| ---------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| One module per feature; export only what others inject                                                                 | `src/*/*.module.ts`, root in `src/app.module.ts`                                                                                    |
| Controllers do HTTP only and return response DTOs, never database documents                                            | `src/devices/devices.controller.ts`, `DeviceDto.from` in `src/devices/dto.ts`                                                       |
| Services hold the rules, with constructor injection                                                                    | `src/devices/devices.service.ts`, `src/readings/readings.service.ts`                                                                |
| Validation: DTOs with class-validator, a global `ValidationPipe` registered as `APP_PIPE` (so tests get it too)        | `src/*/dto.ts`, `src/app.module.ts`                                                                                                 |
| Typed config with `registerAs`, validated at startup                                                                   | `src/config/`                                                                                                                       |
| Guards and a custom parameter decorator                                                                                | `src/common/api-key.guard.ts`, `src/common/admin.guard.ts`                                                                          |
| Lifecycle hooks: connect on start, flush on shutdown, `enableShutdownHooks()`                                          | `src/ingest/mqtt-listener.ts`, `src/ingest/telegram-processor.ts`, `src/main.ts`                                                    |
| A scheduled job whose interval comes from config: `SchedulerRegistry.addInterval`                                      | `src/readings/readings-rollup.ts`                                                                                                   |
| Part of a first-party package on its own: `HttpWebhookTransport` from `@nestjs/webhooks`, without its module or stores | `src/webhooks/webhook-sender.ts`                                                                                                    |
| Events inside the app: `EventEmitter2.emitAsync` and `@OnEvent`, relayed to other pods                                 | `DevicesService`, `TelegramProcessor.evict`, `src/devices/device-events.ts`                                                         |
| OpenAPI from decorators, typed responses, every error documented with one shared schema                                | `@ApiProperty`, `@ApiOkResponse`, `@ApiNotFoundResponse` etc., `src/common/error-response.dto.ts`, `SwaggerModule` in `src/main.ts` |
| Liveness and readiness                                                                                                 | `src/health/health.controller.ts`                                                                                                   |
| A second entry point with its own small module (no database), from the same code and image                             | `src/bridge.ts`, `src/bridge/bridge.module.ts`                                                                                      |
| Consumers that commit only finished work: AMQP acks per message, Kafka offsets per partition                           | `src/ingest/amqp-consumer.ts`, `src/common/kafka.ts` (`ConsumeLoop`)                                                                |
| Testing the whole app against a real database                                                                          | `test/tenancy.e2e-spec.ts`, env in `test/e2e-env.ts`                                                                                |

## Where each MongoDB idea lives

| Idea                                                                                                      | Where                                                         |
| --------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------- |
| Schema classes with `@Schema`/`@Prop` (Mongoose)                                                          | `src/*/*.schema.ts`                                           |
| Unique index, with the duplicate-key error mapped to 409 instead of checking first                        | `device.schema.ts`, `DevicesService.commission`               |
| Soft delete: a partial unique index (`deletedAt: null`), so only live devices must be unique              | `device.schema.ts`, `DevicesService.remove`/`restore`         |
| Replacing an index: Mongoose builds new ones but never drops old ones                                     | `DevicesService.onModuleInit`                                 |
| Every query scoped to the tenant, so another tenant's device is simply not found                          | `DevicesService`, `ReadingsService`                           |
| **Time-series collection** (`timeField`, `metaField`, `granularity`, TTL)                                 | `src/readings/reading.schema.ts`                              |
| Compound indexes that match the queries                                                                   | bottom of `reading.schema.ts` and `device.schema.ts`          |
| Aggregation: `$match` → `$group` by `$dateTrunc` → `$sort`, with the field name whitelisted               | `ReadingsService.series`                                      |
| Batched writes: unordered `insertMany`, `bulkWrite`                                                       | `ReadingsWriter.insertBatch`, `DevicesService.recordLastSeen` |
| Counting upserts from several writers: `$inc`, `$min`, `$max` with `upsert`                               | `DiscoveredDevicesService.record`                             |
| An anti-join: `$lookup` with a pipeline, then `$match` on an empty array                                  | `DiscoveredDevicesService.list`                               |
| A rollup with `$merge` (`on` a unique index, `whenMatched: 'replace'`), and a lease                       | `ReadingsRollup`, used by `ReadingsService.series`            |
| A job queue: lease with `findOneAndUpdate`, outcome fenced by the lease owner, backoff in `nextAttemptAt` | `WebhookSender`                                               |
| Edge detection across writers: a conditional upsert whose duplicate-key error means "no change"           | `WebhooksService.transition`                                  |
| A capped collection and a tailable cursor as a message bus between pods (no replica set)                  | `DeviceEventsRelay` in `src/devices/device-events.ts`         |
| A unique key beside a time series, which can't have one                                                   | `ReadingsWriter.claimKeys`                                    |
| Idempotent writes of at-least-once input: upsert by the producer's id                                     | `AnalyticsService.saveRoomStats`/`saveAlert`                  |
| `.lean()` and projections on read paths                                                                   | `devices.service.ts`, `readings.service.ts`                   |

Look inside with `docker compose exec mongo mongosh sensorgrid`, then for example `db.readings.find().limit(3)` and `db.readings.getIndexes()`. To see whether the index is used: `db.readings.find({"meta.deviceId": "<eurid>"}).sort({ts:-1}).explain("executionStats")`.

## Exercises

1. **Read the flow.** Follow one telegram from `scripts/simulate.ts` to a row in `readings`. Why does `meta` hold the tenant and device but not the values?
2. **Add a profile.** Add `F6-02-01` (rocker switch, RORG `F6`): it has no LRN bit and its status byte matters. Write the decoder test first.
3. **Discovered devices.** Instead of dropping unknown radios, keep a `discoveredDevices` collection (EURID, first and last seen, gateway, count) and add `GET /devices/discovered`. Use an upsert with `$setOnInsert` and `$inc`. _Done, with changes: "Discovered radios"._
4. **Cache invalidation.** Deleting a device leaves it in the ingest cache for 30 s. Fix that with `@nestjs/event-emitter` (`device.deleted` → evict). _Done: "Device changes reach every pod"._
5. **Rollups.** Fill a `readings_hourly` collection with `$merge` from a scheduled job (`@nestjs/schedule`) and use it in `series` for ranges over 2 days. Compare `explain()` before and after. _Done: "Hourly rollups"._
6. **Webhooks.** Let a tenant register a URL and a threshold (for example `co2Ppm > 1000`) and POST when it's crossed. Sign the body with HMAC and retry with backoff. _Done: "Webhooks"._
7. **Dedupe in memory on Kafka.** The Kafka path keys telegrams by EURID, so all copies of one device's telegrams reach the same instance, and `INGEST_DEDUPE=memory` could replace the MongoDB key (bench section 6 shows why it can't with an MQTT shared subscription). Try it with three ingest pods. What happens to the window during a rebalance? _Answered under "Checked" in "Kafka and Flink"._
8. **Sharding.** If `readings` were sharded, what would the shard key be, and why not `ts` alone? _Answered and measured: "Sharding `readings`"._
9. **Load.** Run `bun run demo:sim 2000` and watch `/ingest/stats`. What breaks first: the broker, Node's event loop, or MongoDB? Measure before changing anything. _Measured: "Load: what breaks first"._

## Not done on purpose

- No user accounts: one API key per tenant, stored as a SHA-256 hash.
- Locally (docker compose), no MQTT auth or TLS on Mosquitto, and none on Kafka: the benchmarks measured that setup. RabbitMQ has a dev user, but no TLS either. On k3s the Kafka path has both ("Authentication and TLS").
- docker compose runs one Kafka node (replication factor 1); the k3s overlay runs three with `min.insync.replicas=2`, all on Kiri's one node.
- Acknowledged on receipt by default, so a crash loses the batch buffer (`INGEST_ACK=after-write` and bench section 5).
- Duplicates from several gateways are kept unless `INGEST_DEDUPE` is set (bench section 6).
- The landing-mode compactor runs on every instance; a real deployment needs a lock.
