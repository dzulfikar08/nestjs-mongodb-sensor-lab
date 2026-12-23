import {
  Inject,
  Injectable,
  Logger,
  OnApplicationBootstrap,
  OnModuleDestroy,
} from '@nestjs/common';
import { OnEvent } from '@nestjs/event-emitter';
import { InjectModel } from '@nestjs/mongoose';
import {
  HttpWebhookTransport,
  NonRetryableWebhookError,
  WebhookDestinationBlockedError,
} from '@nestjs/webhooks';
import { Model, Types } from 'mongoose';
import { errorDetail } from '@/common/errors.js';
import {
  webhooksConfig,
  type WebhooksConfig,
} from '@/config/webhooks.config.js';
import { messageId } from './dto.js';
import { retryDelayMs, signatureHeaders } from './signing.js';
import { WebhookDelivery, type DeliveryStatus } from './webhook.schema.js';
import { WEBHOOKS_QUEUED, WebhooksService } from './webhooks.service.js';

// Deliveries sent at once by one process.
const CONCURRENCY = 8;
// A lease outlives an attempt by this much, so a slow endpoint isn't sent the same
// delivery by a second pod while the first still waits for its answer.
const LEASE_MARGIN_MS = 30_000;

// Sends due deliveries: leases one (a conditional update, so two pods never take the
// same), signs it, POSTs it, and records the outcome, fenced by the lease. A crash
// mid-attempt leaves the lease to expire, and the delivery is sent again: receivers
// skip a webhook-id they have seen (Standard Webhooks).
//
// The HTTP request is @nestjs/webhooks's HttpWebhookTransport, on its own: https only,
// no credentials in the URL, every address the host resolves to checked (loopback,
// private, link-local and cloud metadata refused) and the socket pinned to the address
// that was checked (no DNS rebinding), no redirects followed, the answer cut at 4 KB.
// The rest of that package needs its outbox and a store, which have no MongoDB version.
@Injectable()
export class WebhookSender implements OnApplicationBootstrap, OnModuleDestroy {
  private readonly log = new Logger(WebhookSender.name);
  private readonly owner = new Types.ObjectId().toHexString();
  private readonly transport: HttpWebhookTransport;
  private timer?: NodeJS.Timeout;
  private running?: Promise<void>;
  private again = false;
  private stopped = false;

  constructor(
    @InjectModel(WebhookDelivery.name)
    private readonly deliveries: Model<WebhookDelivery>,
    private readonly webhooks: WebhooksService,
    @Inject(webhooksConfig.KEY) private readonly config: WebhooksConfig,
  ) {
    this.transport = new HttpWebhookTransport({
      allowHttp: config.allowHttp,
      allowPrivateNetworks: config.allowPrivate,
    });
  }

  onApplicationBootstrap(): void {
    if (!this.config.send) return;
    this.timer = setInterval(() => this.kick(), this.config.pollMs);
    this.timer.unref();
    this.kick();
  }

  async onModuleDestroy(): Promise<void> {
    this.stopped = true;
    clearInterval(this.timer);
    await this.running;
  }

  // Sends what is due now; if it's already sending, goes round once more after.
  @OnEvent(WEBHOOKS_QUEUED)
  kick(): void {
    if (!this.config.send || this.stopped) return;
    if (this.running) {
      this.again = true;
      return;
    }
    this.running = this.drain()
      .catch((err) => this.log.warn(`webhook sender: ${errorDetail(err)}`))
      .finally(() => {
        this.running = undefined;
        if (this.again) {
          this.again = false;
          this.kick();
        }
      });
  }

  // For tests: resolves when nothing is being sent.
  async idle(): Promise<void> {
    while (this.running) await this.running;
  }

  private async drain(): Promise<void> {
    const workers = Array.from({ length: CONCURRENCY }, async () => {
      for (let d; !this.stopped && (d = await this.claim());)
        await this.send(d);
    });
    await Promise.all(workers);
  }

  private claim() {
    const now = new Date();
    return this.deliveries
      .findOneAndUpdate(
        {
          status: 'pending',
          nextAttemptAt: { $lte: now },
          lockedUntil: { $lte: now },
        },
        {
          $set: {
            lockedUntil: new Date(
              now.getTime() + this.config.timeoutMs + LEASE_MARGIN_MS,
            ),
            owner: this.owner,
          },
        },
        { sort: { nextAttemptAt: 1 }, returnDocument: 'after' },
      )
      .lean();
  }

  private async send(d: WebhookDelivery): Promise<void> {
    const attempts = d.attempts + 1;
    const webhook = await this.webhooks.findForSending(d.webhookId);
    if (!webhook)
      return this.finish(d, attempts, 'failed', {
        lastError: 'webhook deleted',
      });
    const id = messageId(d);
    let status: number | undefined;
    let error: string | undefined;
    let retry = true;
    try {
      const res = await this.transport.send(
        {
          url: webhook.url,
          headers: signatureHeaders(webhook.secret, id, d.body, new Date()),
          body: d.body,
          endpointId: d.webhookId.toHexString(),
          deliveryId: d._id.toHexString(),
          messageId: id,
          type: d.type,
        },
        {
          signal: AbortSignal.timeout(this.config.timeoutMs),
          attempt: attempts,
        },
      );
      status = res.statusCode;
      if (status >= 200 && status < 300)
        return this.finish(d, attempts, 'delivered', { lastStatus: status });
      error = `HTTP ${status}`;
    } catch (err) {
      error = errorDetail(err);
      // A blocked address won't unblock itself: no retries.
      retry = !(
        err instanceof WebhookDestinationBlockedError ||
        err instanceof NonRetryableWebhookError
      );
    }
    if (!retry || attempts >= this.config.maxAttempts)
      return this.finish(d, attempts, 'failed', {
        lastStatus: status,
        lastError: error,
      });
    const next = new Date(
      Date.now() + retryDelayMs(attempts, this.config.retryBaseMs),
    );
    await this.finish(d, attempts, 'pending', {
      lastStatus: status,
      lastError: error,
      nextAttemptAt: next,
    });
  }

  // Only while this process still holds the lease: if it ran out and another pod took
  // the delivery, that pod records the outcome.
  private async finish(
    d: WebhookDelivery,
    attempts: number,
    status: DeliveryStatus,
    fields: Partial<WebhookDelivery>,
  ): Promise<void> {
    const res = await this.deliveries.updateOne(
      { _id: d._id, owner: this.owner, lockedUntil: d.lockedUntil },
      {
        $set: {
          status,
          attempts,
          lockedUntil: new Date(0),
          ...(status === 'delivered' ? { deliveredAt: new Date() } : {}),
          ...fields,
        },
      },
    );
    if (res.matchedCount === 0)
      this.log.warn(
        `delivery ${messageId(d)}: lease lost before its outcome was recorded`,
      );
    else if (status === 'failed')
      this.log.warn(
        `delivery ${messageId(d)} failed after ${attempts} attempts: ${fields.lastError}`,
      );
  }
}
