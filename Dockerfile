# The sensorgrid app on Bun, for k8s/ (or plain docker run).
#   docker build -t sensorgrid:dev .
# Not a single binary: `bun build --compile` bundles Mongoose too, and it then fails at
# runtime (a readonly property error), so the image ships dist/ plus node_modules.
#
# Multi-arch (CI builds linux/amd64 and linux/arm64; Kiri's k3s node is arm64): every RUN
# but one happens on the build machine's own platform ($BUILDPLATFORM), which works
# because the output is plain JavaScript (no native modules in the runtime dependencies).
# The exception is the final stage's apk upgrade, which CI runs under QEMU for arm64.
ARG BUN_IMAGE=oven/bun:1.5-alpine@sha256:7e147893b5d516a55e86dddb9e2613c9ff255533f43d88ae870f5fc86e897645

FROM --platform=$BUILDPLATFORM ${BUN_IMAGE} AS build
WORKDIR /app
COPY package.json bun.lock bunfig.toml ./
RUN bun install --frozen-lockfile
COPY tsconfig.json tsconfig.build.json ./
# The Avro schemas (src/common/schema-registry.ts imports them; the bundle inlines them).
COPY schemas ./schemas
COPY src ./src
RUN bun run build

# Runtime dependencies only: the bundle keeps packages external (see "build" in package.json).
FROM --platform=$BUILDPLATFORM ${BUN_IMAGE} AS deps
WORKDIR /app
COPY package.json bun.lock bunfig.toml ./
RUN bun install --frozen-lockfile --production

FROM ${BUN_IMAGE}
# The Bun image is built on an Alpine snapshot that falls behind on security fixes
# (CI's Grype scan found high and critical CVEs in busybox, OpenSSL and zlib). Take the
# fixed packages; the scan checks the result.
RUN apk upgrade --no-cache
WORKDIR /app
ENV NODE_ENV=production
COPY package.json ./
COPY --from=deps /app/node_modules ./node_modules
COPY --from=build /app/dist ./dist
# The image's bun user, by number: Kubernetes can only enforce runAsNonRoot on a numeric UID.
USER 1000:1000
EXPOSE 3000
# Bun receives SIGTERM directly (no shell), so Nest's shutdown hooks run on a pod stop.
CMD ["bun", "dist/main.js"]
