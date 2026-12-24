import { registerAs } from '@nestjs/config';
import { int, optional } from './env.js';

// The Mosquitto metrics exporter (src/broker-metrics.ts), a sidecar in Mosquitto's pod.
export const brokerMetricsConfig = registerAs('brokerMetrics', () => ({
  // Mosquitto's localhost-only listener, which lets anonymous clients read $SYS and
  // nothing else (k8s/overlays/kafka/mosquitto.conf).
  mqttUrl:
    optional(process.env, 'BROKER_METRICS_MQTT_URL') ?? 'mqtt://127.0.0.1:1883',
  port: int(process.env, 'BROKER_METRICS_PORT', 9234, 1),
  // Mosquitto publishes $SYS every sys_interval (10 s by default). No update for this
  // long and mosquitto_up turns 0.
  staleMs: int(process.env, 'BROKER_METRICS_STALE_MS', 60_000, 1000),
}));

export type BrokerMetricsConfig = ReturnType<typeof brokerMetricsConfig>;
