# The sensorgrid app on Bun, for k8s/ (or plain docker run).
#   docker build -t sensorgrid:dev .
# Not a single binary: `bun build --compile` bundles Mongoose too, and it then fails at
# runtime (a readonly property error), so the image ships dist/ plus node_modules.
ARG BUN_IMAGE=oven/bun:1.5-alpine@sha256:7e147893b5d516a55e86dddb9e2613c9ff255533f43d88ae870f5fc86e897645

FROM ${BUN_IMAGE} AS build
WORKDIR /app
COPY package.json bun.lock bunfig.toml ./
RUN bun install --frozen-lockfile
COPY tsconfig.json tsconfig.build.json ./
COPY src ./src
RUN bun run build

FROM ${BUN_IMAGE}
WORKDIR /app
ENV NODE_ENV=production
COPY package.json bun.lock bunfig.toml ./
# Runtime dependencies only: the bundle keeps packages external (see "build" in package.json).
RUN bun install --frozen-lockfile --production && rm -rf /root/.bun/install/cache
COPY --from=build /app/dist ./dist
# The image's bun user, by number: Kubernetes can only enforce runAsNonRoot on a numeric UID.
USER 1000:1000
EXPOSE 3000
# Bun receives SIGTERM directly (no shell), so Nest's shutdown hooks run on a pod stop.
CMD ["bun", "dist/main.js"]
