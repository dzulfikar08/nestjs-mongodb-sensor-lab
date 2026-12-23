import {
  BadRequestException,
  Inject,
  Injectable,
  Logger,
  NotFoundException,
  OnApplicationBootstrap,
  OnModuleDestroy,
} from '@nestjs/common';
import { EventEmitter2 } from '@nestjs/event-emitter';
import { InjectModel } from '@nestjs/mongoose';
import { isValidObjectId, Model, mongo, Types } from 'mongoose';
import { errorDetail } from '@/common/errors.js';
import {
  webhooksConfig,
  type WebhooksConfig,
} from '@/config/webhooks.config.js';
import { DevicesService } from '@/devices/devices.service.js';
import { PROFILES } from '@/profiles/eep.js';
import type { Reading } from '@/readings/reading.schema.js';
import type { CreateWebhookDto } from './dto.js';
import { newSecret } from './signing.js';
import { Webhook, WebhookDelivery, WebhookState } from './webhook.schema.js';

// Emitted after deliveries are queued, so this process's sender starts at once.
export const WEBHOOKS_QUEUED = 'webhooks.queued';
export const MAX_WEBHOOKS_PER_TENANT = 20;
const DUPLICATE_KEY = 11000;

// A webhook without its secret: what is read for listing and checking.
type Rule = Omit<Webhook, 'secret'>;
type Step = { above: boolean; value: number; at: Date };
type Page = { limit: number; offset: number };

// The tenant's webhooks (the API), and the check of every stored batch against them
// (the ingest). Sending is WebhookSender's.
@Injectable()
export class WebhooksService
  implements OnApplicationBootstrap, OnModuleDestroy
{
  private readonly log = new Logger(WebhooksService.name);
  // Every tenant's rules, by tenant id. Reread every WEBHOOKS_REFRESH_MS and after a
  // change through this process: the ingest checks each batch against it without a query.
  private rules = new Map<string, Rule[]>();
  private refreshTimer?: NodeJS.Timeout;

  constructor(
    @InjectModel(Webhook.name) private readonly webhooks: Model<Webhook>,
    @InjectModel(WebhookState.name)
    private readonly states: Model<WebhookState>,
    @InjectModel(WebhookDelivery.name)
    private readonly deliveries: Model<WebhookDelivery>,
    private readonly devices: DevicesService,
    private readonly events: EventEmitter2,
    @Inject(webhooksConfig.KEY) private readonly config: WebhooksConfig,
  ) {}

  async onApplicationBootstrap(): Promise<void> {
    await this.refresh();
    this.refreshTimer = setInterval(
      () => void this.refresh(),
      this.config.refreshMs,
    );
    this.refreshTimer.unref();
  }

  onModuleDestroy(): void {
    clearInterval(this.refreshTimer);
  }

  async create(tenantId: string, dto: CreateWebhookDto): Promise<Webhook> {
    const url = new URL(dto.url);
    if (url.protocol !== 'https:' && !this.config.allowHttp)
      throw new BadRequestException('url must be https');
    if (url.username || url.password)
      throw new BadRequestException('url must not contain credentials');
    if (dto.deviceId) {
      const device = await this.devices.get(tenantId, dto.deviceId);
      if (!PROFILES[device.eep].fields.includes(dto.field))
        throw new BadRequestException(
          `${device.eep} has no ${dto.field}; it has ${PROFILES[device.eep].fields.join(', ')}`,
        );
    }
    const tenant = new Types.ObjectId(tenantId);
    // Checked, then inserted: two concurrent requests can both pass and make 21. A
    // limit against runaway scripts, not a quota, so that's fine.
    if (
      (await this.webhooks.countDocuments({ tenantId: tenant })) >=
      MAX_WEBHOOKS_PER_TENANT
    )
      throw new BadRequestException(
        `at most ${MAX_WEBHOOKS_PER_TENANT} webhooks per tenant`,
      );
    const webhook = await this.webhooks.create({
      tenantId: tenant,
      url: url.toString(),
      field: dto.field,
      op: dto.op,
      threshold: dto.threshold,
      deviceId: dto.deviceId,
      secret: newSecret(),
      createdAt: new Date(),
    });
    await this.refresh();
    return webhook.toObject();
  }

  list(tenantId: string, page: Page): Promise<Rule[]> {
    return this.webhooks
      .find({ tenantId: new Types.ObjectId(tenantId) }, { secret: 0 })
      .sort({ createdAt: -1, _id: -1 })
      .skip(page.offset)
      .limit(page.limit)
      .lean();
  }

  // Its pending deliveries fail when the sender picks them up ("webhook deleted").
  async remove(tenantId: string, id: string): Promise<void> {
    const res = await this.webhooks.deleteOne(this.owned(tenantId, id));
    if (res.deletedCount === 0)
      throw new NotFoundException(`webhook ${id} not found`);
    await this.states.deleteMany({ _id: { $regex: `^${id}:` } });
    await this.refresh();
  }

  async listDeliveries(
    tenantId: string,
    id: string,
    page: Page,
  ): Promise<WebhookDelivery[]> {
    const webhook = await this.webhooks.exists(this.owned(tenantId, id));
    if (!webhook) throw new NotFoundException(`webhook ${id} not found`);
    return this.deliveries
      .find({ webhookId: webhook._id })
      .sort({ createdAt: -1, _id: -1 })
      .skip(page.offset)
      .limit(page.limit)
      .lean();
  }

  // For the sender: the URL and the secret.
  findForSending(id: Types.ObjectId) {
    return this.webhooks.findById(id, { url: 1, secret: 1 }).lean();
  }

  // Called by the ingest after each stored batch. Nothing to do, and no query, while
  // no tenant has a webhook.
  async evaluate(batch: readonly Reading[]): Promise<void> {
    if (this.rules.size === 0) return;
    // Each webhook's answers per device, in reading order.
    const steps = new Map<
      string,
      { rule: Rule; deviceId: string; steps: Step[] }
    >();
    for (const r of batch) {
      for (const rule of this.rules.get(r.meta.tenantId.toHexString()) ?? []) {
        if (rule.deviceId && rule.deviceId !== r.meta.deviceId) continue;
        const raw = r.values[rule.field];
        if (raw === undefined) continue;
        const value = typeof raw === 'boolean' ? Number(raw) : raw;
        const above =
          rule.op === '>' ? value > rule.threshold : value < rule.threshold;
        const key = `${rule._id.toHexString()}:${r.meta.deviceId}`;
        let entry = steps.get(key);
        if (!entry)
          steps.set(
            key,
            (entry = { rule, deviceId: r.meta.deviceId, steps: [] }),
          );
        entry.steps.push({ above, value, at: r.ts });
      }
    }
    const queued: WebhookDelivery[] = [];
    const now = new Date();
    for (const [key, { rule, deviceId, steps: all }] of steps) {
      all.sort((a, b) => a.at.getTime() - b.at.getTime());
      // Only where the answer changes from one reading to the next.
      const changes = all.filter(
        (s, i) => i === 0 || s.above !== all[i - 1].above,
      );
      for (const step of changes) {
        const type = await this.transition(key, step);
        if (type) queued.push(this.delivery(rule, deviceId, step, type, now));
      }
    }
    if (queued.length === 0) return;
    await this.deliveries.insertMany(queued);
    this.events.emit(WEBHOOKS_QUEUED);
  }

  // Records the answer and says whether it is news: one conditional upsert, so of two
  // pods that see a crossing, one sends it. The filter matches only a state with the
  // other answer and an older reading. No match, and the upsert's insert hits the
  // existing _id: same answer (or a newer reading), nothing to send.
  private async transition(
    key: string,
    { above, at }: Step,
  ): Promise<'threshold.crossed' | 'threshold.cleared' | undefined> {
    try {
      const res = await this.states.updateOne(
        { _id: key, above: { $ne: above }, at: { $lt: at } },
        { $set: { above, at } },
        { upsert: true },
      );
      if (res.upsertedCount) return above ? 'threshold.crossed' : undefined;
      if (res.modifiedCount)
        return above ? 'threshold.crossed' : 'threshold.cleared';
      return undefined;
    } catch (err) {
      if (!(
        err instanceof mongo.MongoServerError && err.code === DUPLICATE_KEY
      ))
        throw err;
      // Same answer: move its time on, so a late reading older than this one can't
      // flip it.
      await this.states.updateOne(
        { _id: key, above, at: { $lt: at } },
        { $set: { at } },
      );
      return undefined;
    }
  }

  private delivery(
    rule: Rule,
    deviceId: string,
    step: Step,
    type: string,
    now: Date,
  ): WebhookDelivery {
    const body = JSON.stringify({
      type,
      timestamp: now.toISOString(),
      data: {
        webhookId: rule._id.toHexString(),
        deviceId,
        field: rule.field,
        op: rule.op,
        threshold: rule.threshold,
        value: step.value,
        at: step.at.toISOString(),
      },
    });
    return {
      _id: new Types.ObjectId(),
      webhookId: rule._id,
      tenantId: rule.tenantId,
      type,
      body,
      status: 'pending',
      attempts: 0,
      nextAttemptAt: now,
      lockedUntil: new Date(0),
      createdAt: now,
    };
  }

  private async refresh(): Promise<void> {
    try {
      const all = await this.webhooks.find({}, { secret: 0 }).lean();
      const rules = new Map<string, Rule[]>();
      for (const w of all) {
        const t = w.tenantId.toHexString();
        rules.set(t, [...(rules.get(t) ?? []), w]);
      }
      this.rules = rules;
    } catch (err) {
      this.log.warn(`webhooks not reread: ${errorDetail(err)}`);
    }
  }

  // Another tenant's webhook, or a malformed id, is "not found".
  private owned(tenantId: string, id: string) {
    if (!isValidObjectId(id))
      throw new NotFoundException(`webhook ${id} not found`);
    return {
      _id: new Types.ObjectId(id),
      tenantId: new Types.ObjectId(tenantId),
    };
  }
}
