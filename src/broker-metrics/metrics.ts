// Mosquitto's $SYS counters as Prometheus metrics. Only the ones the alerts and a
// dashboard need: what was dropped, what is queued, who is connected, what flows.
const METRICS = [
  {
    topic: '$SYS/broker/publish/messages/dropped',
    name: 'mosquitto_publish_messages_dropped_total',
    type: 'counter',
    help: 'PUBLISH messages the broker dropped: a client queue was full (max_queued_messages) or a QoS 0 message had nowhere to go.',
  },
  {
    topic: '$SYS/broker/store/messages/count',
    name: 'mosquitto_store_messages',
    type: 'gauge',
    help: 'Messages the broker holds: queued for clients, in flight, retained.',
  },
  {
    topic: '$SYS/broker/clients/connected',
    name: 'mosquitto_clients_connected',
    type: 'gauge',
    help: 'Clients connected now.',
  },
  {
    topic: '$SYS/broker/publish/messages/received',
    name: 'mosquitto_publish_messages_received_total',
    type: 'counter',
    help: 'PUBLISH messages received from clients.',
  },
  {
    topic: '$SYS/broker/publish/messages/sent',
    name: 'mosquitto_publish_messages_sent_total',
    type: 'counter',
    help: 'PUBLISH messages sent to clients.',
  },
] as const;

export const SYS_TOPICS = METRICS.map((m) => m.topic);

export class BrokerMetrics {
  private readonly values = new Map<string, number>();
  private updatedAt = 0;

  // One $SYS message. Returns false for a topic or value it doesn't use.
  update(topic: string, payload: string, now = Date.now()): boolean {
    if (!(SYS_TOPICS as readonly string[]).includes(topic)) return false;
    const value = Number(payload.trim());
    if (payload.trim() === '' || !Number.isFinite(value)) return false;
    this.values.set(topic, value);
    this.updatedAt = now;
    return true;
  }

  // Prometheus text format. mosquitto_up is 1 while $SYS updates keep arriving.
  render(staleMs: number, now = Date.now()): string {
    const up = this.updatedAt > 0 && now - this.updatedAt <= staleMs ? 1 : 0;
    const lines = [
      '# HELP mosquitto_up 1 if the broker sent $SYS updates recently.',
      '# TYPE mosquitto_up gauge',
      `mosquitto_up ${up}`,
    ];
    for (const m of METRICS) {
      const value = this.values.get(m.topic);
      if (value === undefined) continue;
      lines.push(`# HELP ${m.name} ${m.help}`, `# TYPE ${m.name} ${m.type}`);
      lines.push(`${m.name} ${value}`);
    }
    return lines.join('\n') + '\n';
  }
}
