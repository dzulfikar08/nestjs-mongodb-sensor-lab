// Gateways publish each telegram to gateways/<gatewayId>/telegrams.
export const TELEGRAM_TOPIC = 'gateways/+/telegrams';

// What a gateway publishes for each radio telegram it hears.
export interface Telegram {
  senderId: string; // EURID: the sender's 32-bit radio ID, 8 hex digits
  rorg: string; // radio telegram type: A5 = 4BS (4 data bytes), D5 = 1BS (1 data byte)
  data: string; // data bytes as hex
  rssi?: number; // signal strength at this gateway, dBm
  receivedAt?: string; // ISO time at the gateway; defaults to now
}

// Parses an MQTT payload. Null for anything that isn't a telegram.
export function parseTelegram(raw: Buffer | string): Telegram | null {
  let t: unknown;
  try {
    t = JSON.parse(raw.toString());
  } catch {
    return null;
  }
  if (typeof t !== 'object' || t === null) return null;
  const { senderId, rorg, data, rssi, receivedAt } = t as Record<
    string,
    unknown
  >;
  if (
    typeof senderId !== 'string' ||
    typeof rorg !== 'string' ||
    typeof data !== 'string'
  )
    return null;
  return {
    senderId,
    rorg,
    data,
    rssi: typeof rssi === 'number' ? rssi : undefined,
    receivedAt: typeof receivedAt === 'string' ? receivedAt : undefined,
  };
}
