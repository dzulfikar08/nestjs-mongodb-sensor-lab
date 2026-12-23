import { hostname } from 'node:os';
import { registerAs } from '@nestjs/config';
import { int, oneOf, optional, required } from './env.js';

// The MQTT-to-Kafka bridge (src/bridge.ts). Kafka settings: kafka.config.ts.
export const bridgeConfig = registerAs('bridge', () => ({
  port: int(process.env, 'PORT', 3000, 1),
  logFormat: oneOf(process.env, 'LOG_FORMAT', ['text', 'json'], 'text'),
  mqttUrl: required(process.env, 'MQTT_URL'),
  // On k3s the broker wants a user and TLS (mqtts://, k8s/overlays/kafka); compose's
  // Mosquitto wants neither. MQTT_CA_FILE: the PEM CA to trust instead of the system's.
  mqttUsername: optional(process.env, 'MQTT_USERNAME'),
  mqttPassword: optional(process.env, 'MQTT_PASSWORD'),
  mqttCaFile: optional(process.env, 'MQTT_CA_FILE'),
  // A persistent session: while the bridge is down, or after a failed send, the broker
  // keeps the telegrams it hasn't acknowledged and sends them again. So the id must be
  // stable across restarts (a StatefulSet's pod name in k8s).
  mqttClientId:
    optional(process.env, 'MQTT_CLIENT_ID') ?? `kafka-bridge-${hostname()}`,
  // Bridges in one share group split the telegrams between them.
  mqttShareGroup: optional(process.env, 'MQTT_SHARE_GROUP') ?? 'kafka-bridge',
}));

export type BridgeConfig = ReturnType<typeof bridgeConfig>;
