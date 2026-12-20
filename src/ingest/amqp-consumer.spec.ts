import { describe, expect, it, mock } from 'bun:test';
import type { ChannelModel, ConsumeMessage } from 'amqplib';
import type { IngestConfig } from '../config/ingest.config.js';
import type { TelegramProcessor } from './telegram-processor.js';

// amqplib's connect is replaced before AmqpConsumer is imported: no broker needed.
const connect = mock(() =>
  Promise.resolve({ on: mock(), close: mock(() => Promise.resolve()) }),
);
await mock.module('amqplib', () => ({ connect }));
const { AmqpConsumer, gatewayOf } = await import('./amqp-consumer.js');

const config = {
  source: 'amqp',
  amqpUrl: 'amqp://u:p@broker:5672',
  amqpQueue: 'sensorgrid.telegrams',
  amqpPrefetch: 1000,
} as IngestConfig;

function fakeChannel() {
  let deliver: (msg: ConsumeMessage | null) => void = () => {};
  const ch = {
    on: mock(),
    prefetch: mock(() => Promise.resolve({})),
    consume: mock((_q: string, cb: typeof deliver, _opts: object) => {
      deliver = cb;
      return Promise.resolve({ consumerTag: 'ctag-1' });
    }),
    ack: mock(),
    nack: mock(),
    cancel: mock(() => Promise.resolve({})),
    checkQueue: mock(() => Promise.resolve({})),
    close: mock(() => Promise.resolve()),
  };
  const model = { createChannel: mock(() => Promise.resolve(ch)) };
  const message = (routingKey: string, body: string) =>
    ({
      fields: { routingKey, deliveryTag: 1 },
      properties: { headers: {} },
      content: Buffer.from(body),
    }) as unknown as ConsumeMessage;
  return {
    ch,
    model: model as unknown as ChannelModel,
    deliver: (msg: ConsumeMessage | null) => deliver(msg),
    message,
  };
}

function processor(handle: (gw: string, raw: Buffer) => Promise<void>) {
  return {
    handle: mock(handle),
    flush: mock(() => Promise.resolve()),
  };
}

const tick = () => new Promise((r) => setTimeout(r, 0));

describe('AmqpConsumer', () => {
  it('sets the prefetch and consumes with manual acks', async () => {
    const { ch, model } = fakeChannel();
    const consumer = new AmqpConsumer(
      processor(() => Promise.resolve()) as unknown as TelegramProcessor,
      config,
    );
    await consumer.setup(model);
    expect(ch.prefetch).toHaveBeenCalledWith(1000);
    expect(ch.consume.mock.calls[0][0]).toBe('sensorgrid.telegrams');
    expect(ch.consume.mock.calls[0][2]).toEqual({ noAck: false });
  });

  it('acks only after the write resolves, with the gateway from the routing key', async () => {
    const { ch, model, deliver, message } = fakeChannel();
    let stored!: () => void;
    const proc = processor(() => new Promise<void>((r) => (stored = r)));
    const consumer = new AmqpConsumer(
      proc as unknown as TelegramProcessor,
      config,
    );
    await consumer.setup(model);
    const msg = message('gateways.gw-2.telegrams', '{"senderId":"X"}');
    deliver(msg);
    expect(proc.handle.mock.calls[0][0]).toBe('gw-2');
    expect(proc.handle.mock.calls[0][1].toString()).toBe('{"senderId":"X"}');
    await tick();
    expect(ch.ack).not.toHaveBeenCalled(); // batch not written yet
    stored();
    await tick();
    expect(ch.ack).toHaveBeenCalledWith(msg);
    expect(ch.nack).not.toHaveBeenCalled();
  });

  it('nacks with requeue when the batch fails, so the queue can dead-letter it', async () => {
    const { ch, model, deliver, message } = fakeChannel();
    const consumer = new AmqpConsumer(
      processor(() =>
        Promise.reject(new Error('insert failed')),
      ) as unknown as TelegramProcessor,
      config,
    );
    await consumer.setup(model);
    const msg = message('gateways.gw-1.telegrams', '{}');
    deliver(msg);
    await tick();
    expect(ch.nack).toHaveBeenCalledWith(msg, false, true);
    expect(ch.ack).not.toHaveBeenCalled();
  });

  it('survives an ack on a closed channel', async () => {
    const { ch, model, deliver, message } = fakeChannel();
    ch.ack.mockImplementation(() => {
      throw new Error('Channel closed');
    });
    const consumer = new AmqpConsumer(
      processor(() => Promise.resolve()) as unknown as TelegramProcessor,
      config,
    );
    await consumer.setup(model);
    deliver(message('gateways.gw-1.telegrams', '{}'));
    await tick(); // no unhandled rejection
    expect(ch.ack).toHaveBeenCalledTimes(1);
  });

  it('stops consuming and flushes before shutdown, then closes', async () => {
    const { ch, model } = fakeChannel();
    const proc = processor(() => Promise.resolve());
    const consumer = new AmqpConsumer(
      proc as unknown as TelegramProcessor,
      config,
    );
    await consumer.setup(model);
    await consumer.onModuleDestroy();
    expect(ch.cancel).toHaveBeenCalledWith('ctag-1');
    expect(proc.flush).toHaveBeenCalledTimes(1);
    // the round trip that makes a quorum queue apply the acks before the close
    expect(ch.checkQueue).toHaveBeenCalledWith('sensorgrid.telegrams');
    await consumer.onApplicationShutdown();
    expect(ch.close).toHaveBeenCalledTimes(1);
  });

  it('acks the last batch before the round trip on shutdown', async () => {
    const { ch, model, deliver, message } = fakeChannel();
    const order: string[] = [];
    let stored!: () => void;
    const proc = {
      handle: mock(() => new Promise<void>((r) => (stored = r))),
      flush: mock(() => {
        stored(); // the final flush writes the batch
        return Promise.resolve();
      }),
    };
    ch.ack.mockImplementation(() => order.push('ack'));
    ch.checkQueue.mockImplementation(() => {
      order.push('round trip');
      return Promise.resolve({});
    });
    const consumer = new AmqpConsumer(
      proc as unknown as TelegramProcessor,
      config,
    );
    await consumer.setup(model);
    deliver(message('gateways.gw-1.telegrams', '{}'));
    await consumer.onModuleDestroy();
    expect(order).toEqual(['ack', 'round trip']);
  });

  it('finds the gateway of a telegram moved back from the dead-letter queue', () => {
    const msg = (routingKey: string, headers: object) =>
      ({ fields: { routingKey }, properties: { headers } }) as ConsumeMessage;
    expect(gatewayOf(msg('gateways.gw-3.telegrams', {}))).toBe('gw-3');
    const moved = msg('sensorgrid.telegrams', {
      'x-death': [{ 'routing-keys': ['gateways.gw-1.telegrams'] }],
    });
    expect(gatewayOf(moved)).toBe('gw-1');
    expect(gatewayOf(msg('something.else', {}))).toBe('unknown');
  });

  it('connects with recovery when the source is amqp', async () => {
    connect.mockClear();
    const consumer = new AmqpConsumer(
      processor(() => Promise.resolve()) as unknown as TelegramProcessor,
      config,
    );
    await consumer.onApplicationBootstrap();
    expect(connect).toHaveBeenCalledTimes(1);
    const [url, opts] = connect.mock.calls[0] as unknown as [
      string,
      { recovery: { waitForConnect: boolean } },
    ];
    expect(url).toBe('amqp://u:p@broker:5672');
    expect(opts.recovery.waitForConnect).toBe(false);
  });

  it('does not connect when the source is mqtt', async () => {
    connect.mockClear();
    const consumer = new AmqpConsumer(
      processor(() => Promise.resolve()) as unknown as TelegramProcessor,
      { ...config, source: 'mqtt' },
    );
    await consumer.onApplicationBootstrap();
    expect(connect).not.toHaveBeenCalled();
  });
});
