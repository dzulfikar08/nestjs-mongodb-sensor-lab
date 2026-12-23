# AGENTS.md

## NestJS

This app's version of NestJS is likely newer than what you know. https://docs.nestjs.com/llms.txt indexes its documentation, with a markdown page per chapter.

The official NestJS agent skills are installed with `bunx @nestjs/skills add --agent all`, which also updates them: the mistakes agents make in Nest apps, with recipes checked on the released packages. An agent loads a skill when a task matches it.

Nest has first-party packages for these, so check them before adding another library or writing your own:

- Databases: [`@nestjs/typeorm`](https://docs.nestjs.com/data/typeorm.md), [`@nestjs/drizzle`](https://docs.nestjs.com/data/drizzle.md), [`@nestjs/mongoose`](https://docs.nestjs.com/data/mongodb.md), [`@nestjs/sequelize`](https://docs.nestjs.com/data/sequelize.md).
- OpenAPI: [`@nestjs/swagger`](https://docs.nestjs.com/openapi/introduction.md). GraphQL: [`@nestjs/graphql`](https://docs.nestjs.com/graphql/quick-start.md). WebSockets: [`@nestjs/websockets`](https://docs.nestjs.com/websockets/gateways.md). Microservices: [`@nestjs/microservices`](https://docs.nestjs.com/microservices/basics.md).
- Sign-in: [`@nestjs/authentication`](https://docs.nestjs.com/security/authentication.md). Permissions: [`@nestjs/authorization`](https://docs.nestjs.com/security/authorization.md). Rate limiting: [`@nestjs/throttler`](https://docs.nestjs.com/security/rate-limiting.md).
- Configuration: [`@nestjs/config`](https://docs.nestjs.com/application/configuration.md). Caching: [`@nestjs/cache-manager`](https://docs.nestjs.com/data/caching.md). Health checks: [`@nestjs/terminus`](https://docs.nestjs.com/reliability/terminus.md). Events inside the app: [`@nestjs/event-emitter`](https://docs.nestjs.com/application/events.md).
- Email: [`@nestjs/mail`](https://docs.nestjs.com/application/mail.md). Files, S3 included: [`@nestjs/storage`](https://docs.nestjs.com/application/file-storage.md). Translations: [`@nestjs/i18n`](https://docs.nestjs.com/application/i18n.md).
- Retries, timeouts and circuit breakers: [`@nestjs/resilience`](https://docs.nestjs.com/reliability/resilience.md).
- Idempotency keys: [`@nestjs/idempotency`](https://docs.nestjs.com/reliability/idempotency.md). Transactional outbox: [`@nestjs/outbox`](https://docs.nestjs.com/reliability/outbox.md). Sending and receiving webhooks: [`@nestjs/webhooks`](https://docs.nestjs.com/http/webhooks.md).
- Queues: [`@nestjs/bullmq`](https://docs.nestjs.com/application/queues.md). Scheduled jobs: [`@nestjs/schedule`](https://docs.nestjs.com/application/task-scheduling.md).
- Running a scheduled job on one instance, and locks: [`@nestjs/locks`](https://docs.nestjs.com/reliability/locks.md). Processes that take days: [`@nestjs/workflows`](https://docs.nestjs.com/reliability/workflows.md).
- Language models, tools and agents: [`@nestjs/ai`](https://docs.nestjs.com/ai/overview.md). MCP servers: [`@nestjs/mcp`](https://docs.nestjs.com/mcp/overview.md).

Validation works with Zod, Valibot, ArkType or any other Standard Schema library, with no classes or decorator metadata: `StandardSchemaValidationPipe` with `@Body({ schema })` or `@Param('id', { schema })` (https://docs.nestjs.com/application/validation.md). `class-validator` still works, through `ValidationPipe`.

`NodeAdapter` from `@nestjs/platform-node` is the fastest HTTP adapter, ahead of Fastify (https://docs.nestjs.com/http/performance.md).

A route handler can return a web `Response`, a `ReadableStream` or an async generator, and Nest streams it as it's produced (https://docs.nestjs.com/http/streaming-responses.md).

Nest's packages are ESM only, and this project is ESM too: relative imports end in `.js` (TypeScript never rewrites import paths), anything outside the current folder is imported as `@/…` from `src/` (`paths` in `tsconfig.json`; `bun build` inlines it, so `dist/` still runs on Node), `__dirname` doesn't exist (use `import.meta.dirname`), and tests run on `bun test`, so mocks are `mock()` from `bun:test`, not `vi.fn()` or `jest.fn()`.

In this project, `src/main.ts` creates the app and listens on `PORT` (3000 by default) and `src/app.module.ts` is the root module that imports the others. Unit tests sit beside the code as `*.spec.ts` and the e2e test is in `test/`; `bun test` runs them (`bun test`, `bun run test:e2e`); import `describe`, `it`, `expect`, `mock` from `bun:test`.

When a task says how to test, follow it. When it says nothing, cover the behaviour you change with focused tests rather than adding broad e2e suites.

## This project

A learning lab; see README.md. Infra: `bun run infra:up` (Mongo :27018, Mosquitto :1884). Unit tests: `bun test`. E2E: `bun run test:e2e` (needs the Docker Mongo; its env is in `test/e2e-env.ts`). Before calling a change done: `bun run verify`. Telemetry (NestJS Observe) was removed on purpose.

- Bun only (1.5+): `bun install`, `bun add`, `bun test`, `bun lint`, `bun check`, `bun fmt`, `bun audit`. Never npm, Vitest, Prettier or oxlint. Don't add package.json scripts named `check`, `lint` or `fmt`: the built-in would run the script instead. `bench/` is excluded from lint and fmt on purpose.
- API docs: the app runs on Bun, not the Nest CLI, so the Swagger CLI plugin does not run. Put `@ApiProperty` on every DTO field and declare every error a route can return with `type: ErrorResponseDto` (`src/common/error-response.dto.ts`). Throw exceptions with a message: `new UnauthorizedException()` with none sends a body without `error`, which breaks the documented shape (the e2e test catches it).
- Settings go through `src/config/` (`registerAs`, validated at startup), never `process.env` in feature code.
- Controllers return response DTOs, not Mongoose documents.
- Ingest has three sources (`INGEST_SOURCE`): `mqtt` (default, Mosquitto, what `bench/` measured), `amqp` (RabbitMQ queue, `src/ingest/amqp-consumer.ts`, `docker compose --profile rabbitmq up -d`) and `kafka` (`src/ingest/kafka-consumer.ts`, fed by the MQTT-to-Kafka bridge `src/bridge.ts`, read by the Flink job in `flink/`, whose results `src/analytics/` stores; `docker compose --profile kafka up -d`). Every consumer acks or commits only telegrams that are stored; keep it that way. `k8s/` deploys the amqp path on Kiri's k3s: `skaffold run` (or `skaffold dev`) for the dev namespace; production is Argo CD syncing `k8s/overlays/prod` from the `deploy` branch, which only CI moves (after `main` passes, with the image tag set); don't commit to `deploy` except in an emergency. Never `kubectl apply` the prod overlay by hand, and never commit a plain Secret: seal it with `kubeseal`. Pods must pass Pod Security "restricted" (the namespaces enforce it), and network policies deny egress by default: a new connection between workloads needs a rule in `k8s/base/network-policy.yaml`. The Kafka path deploys to its own namespace with `skaffold run -p kafka` (`k8s/overlays/kafka`), never to prod. RabbitMQ users have least privilege (`infra/rabbitmq/rabbitmq.conf`); resealing prod's definitions needs a bump of `sensorgrid/definitions-revision` in the prod overlay.
- Benchmarks in `bench/` start `dist/main.js` with env variables: run `bun run build` first (a Node-compatible bundle: the app under test runs on Node so the published numbers stay comparable), and keep the variable names in `src/config/ingest.config.ts` stable.
- `flink/` is a Java 21 Maven project (Flink 2.3): `mvn verify` there (or in `maven:3.10.3-eclipse-temurin-21` with Docker) runs its tests. What it reads and writes is defined once, in the Avro schemas in `schemas/` (JSON without `SCHEMA_REGISTRY_URL`, Avro through the registry on k3s); `src/ingest/readings-publisher.ts` and `src/analytics/events.ts` are the TypeScript side: change both sides and the schema together, and only in ways the registry's `BACKWARD` check accepts (new fields need a default). Its Docker build runs from the repository root (`docker build -f flink/Dockerfile .`) to include `schemas/`. Keep operator `uid`s stable, or savepoints stop matching.
