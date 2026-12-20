# sensorgrid

A small multi-tenant sensor platform, built to learn **NestJS** and **MongoDB** and to measure where they hold up for sensor data and where they don't.

Battery-free radio sensors (temperature, CO2 and humidity, occupancy, door contacts) send short telegrams. Gateways hear them and publish them over MQTT. sensorgrid decodes each telegram by its equipment profile, stores the readings in a MongoDB time-series collection, and serves them through a tenant-scoped REST API with OpenAPI docs.

It's a personal learning lab, not production code, and not based on any vendor's product.

## Write-ups

The benchmarks in [`bench/`](bench/README.md) are written up on my blog:

1. [I thought NestJS and MongoDB were the wrong stack for sensor data, so I measured it](https://dzulfikar.com/articles/sensor-lab-nestjs-mongodb/): backlog drain, time-series write cost by device count, live-traffic cost per batch window, storage and queries against ClickHouse.
2. [My sensor readings arrived 1.8 times each, and a MongoDB time-series collection can't refuse a duplicate](https://dzulfikar.com/articles/sensor-lab-duplicates/): crashes with MQTT acknowledged on receipt or after the write, the broker's in-flight window, and deduplicating copies from overlapping gateways.

Some numbers from them, all on one laptop:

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
  devices/     commissioning, device list, "last seen" state
  readings/    time-series schema, ReadingsService (API reads), ReadingsWriter (ingest writes)
  ingest/      MQTT listener, telegram parser, batching processor, ingest stats
  profiles/    decoders for four equipment profiles, with tests
  health/      /health (liveness) and /ready (MongoDB reachable)
bench/         the benchmarks, their results and notes
scripts/       demo seed and gateway simulator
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
```

Or open http://localhost:3000/docs, click Authorize and paste the key.

| Command            |                                                                                                                                                   |
| ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| `bun test`         | unit tests: profile decoders, telegram parser, config parsing                                                                                     |
| `bun run test:e2e` | the HTTP API against the Docker MongoDB (database `sensorgrid_test`): tenant isolation, validation, error shapes against the OpenAPI docs, health |
| `bun lint`         | type-aware lint; rules in `bunfig.toml`                                                                                                           |
| `bun check`        | type check                                                                                                                                        |
| `bun fmt`          | format (`bun fmt --check` in CI)                                                                                                                  |
| `bun audit --prod` | known vulnerabilities in runtime dependencies                                                                                                     |
| `bun run verify`   | lint, type check, format check, unit tests and build in one go                                                                                    |

GitHub Actions runs the same on every push and PR (`.github/workflows/ci.yml`): lint, type check, format check, unit tests, build, the e2e tests against a MongoDB service container, `bun audit` on runtime dependencies, and a gitleaks secret scan over the whole history.

`bench/` is left out of lint and formatting: it's the code behind the published numbers and stays as it was measured. The app under test in the benchmarks runs on **Node** (`node dist/main.js`, built by `bun run build` as a Node-compatible bundle), so the results stay comparable with the published ones. The numbers were measured with the Nest CLI build; they have not been re-run on the Bun-built bundle. The benchmarks read CPU from `/proc` and the Docker cgroup, so they run on Linux only.

## Configuration

Read once at startup and validated: a bad value stops the app with a message instead of being misread. See `src/config/`.

| Variable                            | Default       |                                                                                |
| ----------------------------------- | ------------- | ------------------------------------------------------------------------------ |
| `PORT`                              | `3000`        |                                                                                |
| `MONGODB_URI`                       | required      |                                                                                |
| `ADMIN_TOKEN`                       | required      | for `POST /tenants` and `/ingest/*`                                            |
| `MQTT_URL`                          | unset         | unset: API only, no ingest                                                     |
| `MQTT_CLIENT_ID`                    | unset         | set: a persistent session, so the broker queues while the ingest is down       |
| `MQTT_SHARE_GROUP`                  | unset         | set: instances in the group share the telegrams                                |
| `INGEST_ACK`                        | `receipt`     | `after-write` holds each MQTT ack until the reading is stored                  |
| `INGEST_BATCH`, `INGEST_FLUSH_MS`   | `500`, `1000` | write when the batch is full or this old                                       |
| `INGEST_SORT`                       | `1`           | sort each batch by device before the insert                                    |
| `INGEST_LAST_SEEN`                  | `1`           | keep each device's latest values on its document                               |
| `INGEST_DEDUPE`, `INGEST_DEDUPE_MS` | `none`        | `memory` (per instance, 2 s window) or `key` (unique key in MongoDB, 1 s slot) |
| `INGEST_MODE`, `COMPACT_MS`         | `direct`, `0` | `landing`: write to a plain collection and compact into the time series        |

The non-default values exist so the benchmarks can compare them; `bench/README.md` has what each one costs.

## The domain in two minutes

- **EURID:** a sensor's 32-bit radio ID, 8 hex digits, printed on the device. It identifies the device in every telegram.
- **Equipment profile (EEP):** how to read a telegram's data bytes. `A5-09-04` is CO2, humidity and temperature. This lab has four, in `src/profiles/eep.ts`. Check the scaling against the public profile specification before trusting it.
- **Telegram types (RORG):** `A5` = 4BS (4 data bytes), `D5` = 1BS (1 byte). Bit 3 of the last byte is the LRN bit: 0 means a teach-in (pairing) telegram, not data.
- **Commissioning:** a tenant registers a EURID and its profile. Telegrams from unregistered radios are counted and dropped.
- **Several gateways** usually hear one telegram, so the same reading arrives more than once.

## Where each NestJS idea lives

| Idea                                                                                                            | Where                                                                                                                               |
| --------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| One module per feature; export only what others inject                                                          | `src/*/*.module.ts`, root in `src/app.module.ts`                                                                                    |
| Controllers do HTTP only and return response DTOs, never database documents                                     | `src/devices/devices.controller.ts`, `DeviceDto.from` in `src/devices/dto.ts`                                                       |
| Services hold the rules, with constructor injection                                                             | `src/devices/devices.service.ts`, `src/readings/readings.service.ts`                                                                |
| Validation: DTOs with class-validator, a global `ValidationPipe` registered as `APP_PIPE` (so tests get it too) | `src/*/dto.ts`, `src/app.module.ts`                                                                                                 |
| Typed config with `registerAs`, validated at startup                                                            | `src/config/`                                                                                                                       |
| Guards and a custom parameter decorator                                                                         | `src/common/api-key.guard.ts`, `src/common/admin.guard.ts`                                                                          |
| Lifecycle hooks: connect on start, flush on shutdown, `enableShutdownHooks()`                                   | `src/ingest/mqtt-listener.ts`, `src/ingest/telegram-processor.ts`, `src/main.ts`                                                    |
| OpenAPI from decorators, typed responses, every error documented with one shared schema                         | `@ApiProperty`, `@ApiOkResponse`, `@ApiNotFoundResponse` etc., `src/common/error-response.dto.ts`, `SwaggerModule` in `src/main.ts` |
| Liveness and readiness                                                                                          | `src/health/health.controller.ts`                                                                                                   |
| Testing the whole app against a real database                                                                   | `test/tenancy.e2e-spec.ts`, env in `test/e2e-env.ts`                                                                                |

## Where each MongoDB idea lives

| Idea                                                                                        | Where                                                         |
| ------------------------------------------------------------------------------------------- | ------------------------------------------------------------- |
| Schema classes with `@Schema`/`@Prop` (Mongoose)                                            | `src/*/*.schema.ts`                                           |
| Unique index, with the duplicate-key error mapped to 409 instead of checking first          | `device.schema.ts`, `DevicesService.commission`               |
| Every query scoped to the tenant, so another tenant's device is simply not found            | `DevicesService`, `ReadingsService`                           |
| **Time-series collection** (`timeField`, `metaField`, `granularity`, TTL)                   | `src/readings/reading.schema.ts`                              |
| Compound indexes that match the queries                                                     | bottom of `reading.schema.ts` and `device.schema.ts`          |
| Aggregation: `$match` → `$group` by `$dateTrunc` → `$sort`, with the field name whitelisted | `ReadingsService.series`                                      |
| Batched writes: unordered `insertMany`, `bulkWrite`                                         | `ReadingsWriter.insertBatch`, `DevicesService.recordLastSeen` |
| A unique key beside a time series, which can't have one                                     | `ReadingsWriter.claimKeys`                                    |
| `.lean()` and projections on read paths                                                     | `devices.service.ts`, `readings.service.ts`                   |

Look inside with `docker compose exec mongo mongosh sensorgrid`, then for example `db.readings.find().limit(3)` and `db.readings.getIndexes()`. To see whether the index is used: `db.readings.find({"meta.deviceId": "<eurid>"}).sort({ts:-1}).explain("executionStats")`.

## Exercises

1. **Read the flow.** Follow one telegram from `scripts/simulate.ts` to a row in `readings`. Why does `meta` hold the tenant and device but not the values?
2. **Add a profile.** Add `F6-02-01` (rocker switch, RORG `F6`): it has no LRN bit and its status byte matters. Write the decoder test first.
3. **Discovered devices.** Instead of dropping unknown radios, keep a `discoveredDevices` collection (EURID, first and last seen, gateway, count) and add `GET /devices/discovered`. Use an upsert with `$setOnInsert` and `$inc`.
4. **Cache invalidation.** Deleting a device leaves it in the ingest cache for 30 s. Fix that with `@nestjs/event-emitter` (`device.deleted` → evict).
5. **Rollups.** Fill a `readings_hourly` collection with `$merge` from a scheduled job (`@nestjs/schedule`) and use it in `series` for ranges over 2 days. Compare `explain()` before and after.
6. **Webhooks.** Let a tenant register a URL and a threshold (for example `co2Ppm > 1000`) and POST when it's crossed. Sign the body with HMAC and retry with backoff.
7. **A log partitioned by device.** Put Redpanda between MQTT and the processor, keyed by EURID, and commit offsets only after the insert. In-memory dedupe then stays exact with several instances (bench section 6 shows why it doesn't with an MQTT shared subscription).
8. **Sharding.** If `readings` were sharded, what would the shard key be, and why not `ts` alone?
9. **Load.** Run `bun run demo:sim 2000` and watch `/ingest/stats`. What breaks first: the broker, Node's event loop, or MongoDB? Measure before changing anything.

## Not done on purpose

- No user accounts: one API key per tenant, stored as a SHA-256 hash.
- No MQTT auth or TLS (local Mosquitto only).
- Acknowledged on receipt by default, so a crash loses the batch buffer (`INGEST_ACK=after-write` and bench section 5).
- Duplicates from several gateways are kept unless `INGEST_DEDUPE` is set (bench section 6).
- The landing-mode compactor runs on every instance; a real deployment needs a lock.
