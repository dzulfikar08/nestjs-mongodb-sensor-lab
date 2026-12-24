// Mosquitto's $SYS counters for Prometheus, a process of its own (dist/broker-metrics.js
// in the image). k8s/overlays/kafka runs it beside Mosquitto, in the same pod: it reads
// $SYS over Mosquitto's localhost-only listener, so it needs no password, and serves
// GET /metrics on BROKER_METRICS_PORT. The alerts on dropped and queued messages
// (k8s/overlays/kafka/alerts.yml) read it.
import { createServer } from 'node:http';
import { connect } from 'mqtt';
import { SYS_TOPICS, BrokerMetrics } from './broker-metrics/metrics.js';
import { brokerMetricsConfig } from './config/broker-metrics.config.js';

const config = brokerMetricsConfig();
const metrics = new BrokerMetrics();
const log = (msg: string) =>
  console.log(JSON.stringify({ at: new Date().toISOString(), msg }));

const client = connect(config.mqttUrl, {
  clientId: `broker-metrics-${process.pid}`,
  reconnectPeriod: 2000,
});
client.on('connect', () => {
  log(`connected to ${config.mqttUrl}`);
  client.subscribe(SYS_TOPICS);
});
client.on('error', (err) => log(err.message));
client.on('message', (topic, payload) =>
  metrics.update(topic, payload.toString()),
);

const server = createServer((req, res) => {
  if (req.url === '/metrics') {
    res.writeHead(200, { 'content-type': 'text/plain; version=0.0.4' });
    res.end(metrics.render(config.staleMs));
  } else {
    res.writeHead(404).end();
  }
});
server.listen(config.port, () => log(`serving /metrics on ${config.port}`));

const stop = () => {
  server.close();
  client.end(false, {}, () => process.exit(0));
};
process.on('SIGTERM', stop);
process.on('SIGINT', stop);
