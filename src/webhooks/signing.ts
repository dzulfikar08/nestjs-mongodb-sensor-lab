import { createHmac, randomBytes } from 'node:crypto';

// Standard Webhooks (https://www.standardwebhooks.com): the receiver checks
// HMAC-SHA256(key, `${id}.${timestamp}.${body}`) against webhook-signature, rejects
// timestamps far from its clock (replays), and skips an id it has already processed
// (our retries resend the same id). Its libraries, and @nestjs/webhooks's
// @VerifyWebhook(), verify this without code of the receiver's own.

const PREFIX = 'whsec_';

// 32 random bytes, base64, with the scheme's prefix.
export function newSecret(): string {
  return PREFIX + randomBytes(32).toString('base64');
}

export function signatureHeaders(
  secret: string,
  id: string,
  body: string,
  now: Date,
): Record<string, string> {
  const key = Buffer.from(secret.slice(PREFIX.length), 'base64');
  const timestamp = Math.floor(now.getTime() / 1000).toString();
  const signature = createHmac('sha256', key)
    .update(`${id}.${timestamp}.${body}`)
    .digest('base64');
  return {
    'content-type': 'application/json',
    'user-agent': 'sensorgrid-webhooks',
    'webhook-id': id,
    'webhook-timestamp': timestamp,
    'webhook-signature': `v1,${signature}`,
  };
}

// When to try again after `attempt` failed attempts: base * 2^(attempt-1), at most an
// hour, minus up to a fifth at random, so endpoints that come back aren't hit by every
// queued delivery in the same second.
export function retryDelayMs(
  attempt: number,
  baseMs: number,
  random = Math.random,
): number {
  const full = Math.min(baseMs * 2 ** (attempt - 1), 60 * 60 * 1000);
  return Math.round(full * (1 - random() * 0.2));
}
