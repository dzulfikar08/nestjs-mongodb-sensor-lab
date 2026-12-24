import { describe, expect, it, mock } from 'bun:test';
import type { MqttClient, Packet } from 'mqtt';
import { pauseReads } from './mqtt-pause.js';

// A client whose packet writer calls back at once, like mqtt.js after a write.
function fakeClient() {
  const written: Packet[] = [];
  const client = {
    _sendPacket(packet: Packet, cb?: () => void) {
      written.push(packet);
      cb?.();
    },
  };
  return { client: client as unknown as MqttClient, written, raw: client };
}

const puback = (id: number) => ({ cmd: 'puback', messageId: id }) as Packet;

describe('pauseReads', () => {
  it('holds the read callback at the limit and lets it go at half', () => {
    const { client, written, raw } = fakeClient();
    let pending = 0;
    const paused = mock(() => {});
    const resumed = mock((_ms: number) => {});
    const wake = pauseReads(client, () => pending, 4, { paused, resumed });
    const next = mock(() => {});

    pending = 3;
    raw._sendPacket(puback(1), next);
    expect(next).toHaveBeenCalledTimes(1); // below the limit: reads on

    pending = 4;
    raw._sendPacket(puback(2), next);
    raw._sendPacket(puback(3), next);
    expect(next).toHaveBeenCalledTimes(1); // held
    expect(written).toHaveLength(3); // the PUBACKs themselves still go out
    expect(paused).toHaveBeenCalledTimes(1);

    pending = 3;
    wake();
    expect(next).toHaveBeenCalledTimes(1); // still above half
    pending = 2;
    wake();
    expect(next).toHaveBeenCalledTimes(3);
    expect(resumed).toHaveBeenCalledTimes(1);

    // Below the limit again, nothing is held, and wake has nothing to do.
    raw._sendPacket(puback(4), next);
    expect(next).toHaveBeenCalledTimes(4);
    wake();
    expect(resumed).toHaveBeenCalledTimes(1);
  });

  it('leaves other packets alone', () => {
    const { client, raw } = fakeClient();
    pauseReads(client, () => 100, 4, { paused: () => {}, resumed: () => {} });
    const cb = mock(() => {});
    raw._sendPacket({ cmd: 'pingreq' }, cb);
    expect(cb).toHaveBeenCalledTimes(1);
  });
});
