import type { MqttClient, Packet } from 'mqtt';

// mqtt.js acknowledges a QoS 1 message (PUBACK) as soon as it has been received, so a
// crash loses every message the app had not finished with. This holds each PUBACK until
// the promise stored under its message id in `pending` resolves (the telegram is in
// MongoDB, or in Kafka for the bridge), so the broker keeps the message and resends it
// after a crash. A rejected promise sends no ack at all: the broker redelivers after a
// reconnect.
// mqtt.js has no option for that, so this wraps its packet writer. Two things follow:
// - The broker only lets so many unacknowledged messages out per client
//   (Mosquitto's max_inflight_messages), and nothing waiting on acks can be bigger.
// - A crash after the work but before the acks resends messages that were handled:
//   duplicates.
// AMQP and Kafka have this built in (ack or commit when done), one reason for those paths.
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
