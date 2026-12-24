import type { MqttClient, Packet } from 'mqtt';

// Stops mqtt.js reading from the broker once `pending()` reaches `max`, and reads again
// when it is back at half (`wake()` checks, call it whenever something settles).
// mqtt.js parses the next packet only once the PUBACK for a QoS 1 message has been
// written (its callback; holdAcks in mqtt-acks.ts uses the same callback). Holding that
// callback stops the parser, the socket stops being read, TCP's window fills, and the
// broker keeps further messages in its queue for this client. Nothing is dropped here.
// Two things follow:
// - QoS 0 messages have no PUBACK and are not held back.
// - A pause longer than the keepalive (60 s by default) misses the broker's PINGRESP,
//   so mqtt.js reconnects; a clean session then loses what the broker queued.
// Apply it after holdAcks, so it holds the callback that holdAcks lets through.
export function pauseReads(
  client: MqttClient,
  pending: () => number,
  max: number,
  events: { paused: () => void; resumed: (pausedMs: number) => void },
): () => void {
  const raw = client as unknown as {
    _sendPacket: (packet: Packet, cb?: () => void, ...rest: unknown[]) => void;
  };
  const send = raw._sendPacket.bind(client);
  let held: (() => void)[] = [];
  let pausedAt = 0;
  raw._sendPacket = (packet, cb, ...rest) => {
    if (packet.cmd !== 'puback' || !cb) return send(packet, cb, ...rest);
    send(
      packet,
      () => {
        if (!pausedAt && pending() < max) return cb();
        if (!pausedAt) {
          pausedAt = Date.now();
          events.paused();
        }
        held.push(cb);
      },
      ...rest,
    );
  };
  return function wake() {
    if (!pausedAt || pending() > max / 2) return;
    const waiting = held;
    held = [];
    const ms = Date.now() - pausedAt;
    pausedAt = 0;
    events.resumed(ms);
    for (const cb of waiting) cb();
  };
}
