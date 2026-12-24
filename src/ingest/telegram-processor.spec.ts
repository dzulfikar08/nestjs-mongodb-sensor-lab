import type { WebhooksService } from '@/webhooks/webhooks.service.js';
import { describe, expect, it } from 'bun:test';
import { Types } from 'mongoose';
import type { IngestConfig } from '@/config/ingest.config.js';
import type { DevicesService } from '@/devices/devices.service.js';
import type {
  DiscoveredDevicesService,
  Sighting,
} from '@/devices/discovered-devices.service.js';
import type { Reading } from '@/readings/reading.schema.js';
import type { ReadingsWriter } from '@/readings/readings.writer.js';
import type { ReadingsPublisher } from './readings-publisher.js';
import { TelegramProcessor } from './telegram-processor.js';

const KNOWN = '0581A3F2';
const tenantId = new Types.ObjectId();

function setup(config: Partial<IngestConfig> = {}) {
  const stored: Reading[] = [];
  const sightings: Sighting[][] = [];
  let failNext = false;
  const known = new Set([KNOWN]);
  let lookups = 0;
  const devices = {
    findForIngest: (eurid: string) => (
      lookups++,
      Promise.resolve(known.has(eurid) ? { tenantId, eep: 'A5-02-05' } : null)
    ),
    recordLastSeen: () => Promise.resolve(),
  } as unknown as DevicesService;
  const writer = {
    insertBatch: (docs: Reading[]) => {
      if (failNext) {
        failNext = false;
        return Promise.reject(new Error('MongoDB is down'));
      }
      stored.push(...docs);
      return Promise.resolve(docs);
    },
  } as unknown as ReadingsWriter;
  const publisher = {
    publish: () => Promise.resolve(),
  } as unknown as ReadingsPublisher;
  const discovered = {
    record: (s: Sighting[]) => (sightings.push(s), Promise.resolve()),
  } as unknown as DiscoveredDevicesService;
  const processor = new TelegramProcessor(
    devices,
    writer,
    publisher,
    discovered,
    { evaluate: () => Promise.resolve() } as unknown as WebhooksService,
    {
      batchSize: 100,
      flushMs: 10,
      dedupe: 'none',
      dedupeMs: 2000,
      updateLastSeen: false,
      discovered: true,
      ...config,
    } as IngestConfig,
  );
  return {
    processor,
    stored,
    sightings,
    known,
    lookups: () => lookups,
    failNextBatch: () => (failNext = true),
  };
}

const telegram = (senderId: string, data: string, receivedAt?: string) =>
  JSON.stringify({ senderId, rorg: 'A5', data, receivedAt });
const at = '2026-12-23T10:00:00.000Z';

describe('TelegramProcessor', () => {
  it('counts readings waiting to be stored and reports each batch', async () => {
    const { processor, stored, failNextBatch } = setup();
    let batches = 0;
    processor.onBatchDone = () => batches++;
    const done = [1, 2, 3].map((i) =>
      processor.handle(
        'gw-1',
        telegram(KNOWN, '0000800A', `2026-12-23T10:00:0${i}.000Z`),
      ),
    );
    await Promise.resolve(); // let the device lookups settle
    await Promise.resolve();
    expect(processor.waiting).toBe(3);
    await Promise.all(done);
    expect(stored).toHaveLength(3);
    expect(processor.waiting).toBe(0);
    expect(batches).toBe(1);

    // A failed batch is reported too, so a paused listener never waits forever.
    failNextBatch();
    const failed = processor.handle('gw-1', telegram(KNOWN, '0000800A', at));
    await expect(failed).rejects.toThrow('MongoDB is down');
    expect(processor.waiting).toBe(0);
    expect(batches).toBe(2);
  });

  it('drops another gateway copy in memory mode', async () => {
    const { processor, stored } = setup({ dedupe: 'memory' });
    const first = processor.handle('gw-1', telegram(KNOWN, '0000800A', at));
    await processor.handle('gw-2', telegram(KNOWN, '0000800A', at));
    await first;
    expect(stored).toHaveLength(1);
    expect(processor.stats.duplicate).toBe(1);
  });

  it('stores a redelivered telegram after its batch failed, in memory mode', async () => {
    const { processor, stored, failNextBatch } = setup({ dedupe: 'memory' });
    failNextBatch();
    await expect(
      processor.handle('gw-1', telegram(KNOWN, '0000800A', at)),
    ).rejects.toThrow('MongoDB is down');
    // The broker sends it again: it is not a repeat of a reading that was never stored.
    await processor.handle('gw-1', telegram(KNOWN, '0000800A', at));
    expect(stored).toHaveLength(1);
    expect(processor.stats.duplicate).toBe(0);
  });

  it('counts unknown radios per EURID and writes them together', async () => {
    const { processor, sightings } = setup();
    await processor.handle('gw-1', telegram('DEADBEEF', '00000008', at));
    await processor.handle(
      'gw-2',
      telegram('deadbeef', '00000008', '2026-12-23T10:00:05.000Z'),
    );
    await processor.handle('gw-1', telegram('not-a-eurid', '00000008', at));
    await new Promise((r) => setTimeout(r, 30));
    expect(sightings).toEqual([
      [
        {
          eurid: 'DEADBEEF',
          rorg: 'A5',
          firstSeenAt: new Date(at),
          lastSeenAt: new Date('2026-12-23T10:00:05.000Z'),
          count: 2,
          gatewayId: 'gw-2',
          rssi: undefined,
        },
      ],
    ]);
    expect(processor.stats.unknownDevice).toBe(3);
  });

  it('records no unknown radios with INGEST_DISCOVERED off', async () => {
    const { processor, sightings } = setup({ discovered: false });
    await processor.handle('gw-1', telegram('DEADBEEF', '00000008', at));
    await processor.onModuleDestroy();
    expect(sightings.flat()).toEqual([]);
  });

  it('asks MongoDB again after a device changes, not before', async () => {
    const { processor, stored, known, lookups } = setup({});
    await processor.handle('gw-1', telegram('0501FFFF', '00000008', at));
    await processor.handle('gw-1', telegram('0501FFFF', '00000009', at));
    expect(lookups()).toBe(1); // cached, as unknown
    known.add('0501FFFF'); // commissioned
    processor.evict({ eurid: '0501FFFF', change: 'commissioned' });
    await processor.handle('gw-1', telegram('0501FFFF', '0000000A', at));
    await processor.flush();
    expect(lookups()).toBe(2);
    expect(stored).toHaveLength(1);
    known.delete('0501FFFF');
    processor.evictAll(); // a missed change: everything is looked up again
    await processor.handle('gw-1', telegram('0501FFFF', '0000000B', at));
    await processor.flush();
    expect(lookups()).toBe(3);
    expect(stored).toHaveLength(1);
  });
});
