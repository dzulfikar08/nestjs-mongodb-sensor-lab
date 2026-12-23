import avro from 'avsc';
import { readFileSync } from 'node:fs';
import type { KafkaConfig } from '@/config/kafka.config.js';
import alertSchema from '../../schemas/alert.avsc' with { type: 'json' };
import readingSchema from '../../schemas/reading.avsc' with { type: 'json' };
import roomStatsSchema from '../../schemas/room-stats.avsc' with { type: 'json' };

// The Avro schemas of the topics between this app and the Flink job (schemas/, which
// the Flink job reads too). Telegrams stay as the gateways send them.
export const schemas = {
  reading: readingSchema as avro.Schema,
  roomStats: roomStatsSchema as avro.Schema,
  alert: alertSchema as avro.Schema,
};

// How a topic's values are written. JSON without a schema registry (docker compose, the
// benchmarks); with SCHEMA_REGISTRY_URL, Avro in the registry's wire format: a zero
// byte, the schema id (4 bytes, big endian), then the Avro binary.
export interface Codec<T> {
  encode(value: T): Promise<Buffer>;
  // null for a message that isn't valid (skipped by the caller); throws when the
  // registry can't be asked, so the message is retried rather than skipped.
  decode(data: Buffer): Promise<T | null>;
}

export class JsonCodec<T> implements Codec<T> {
  encode(value: T) {
    return Promise.resolve(Buffer.from(JSON.stringify(value)));
  }

  decode(data: Buffer) {
    try {
      return Promise.resolve(JSON.parse(data.toString()) as T);
    } catch {
      return Promise.resolve(null);
    }
  }
}

export type RegistryConfig = NonNullable<KafkaConfig['schemaRegistry']>;

// The few calls of the Confluent Schema Registry API this app needs (Karapace on k3s
// speaks it): register a schema under a subject, and fetch one by id. HTTPS with the
// lab CA and basic auth as each client's own user, as on k3s.
export class SchemaRegistry {
  private readonly headers: Record<string, string>;
  private readonly ca?: Buffer;
  private readonly byId = new Map<number, Promise<string | null>>();

  constructor(private readonly config: RegistryConfig) {
    this.headers = {
      'content-type': 'application/vnd.schemaregistry.v1+json',
      ...(config.username && {
        authorization: `Basic ${Buffer.from(`${config.username}:${config.password}`).toString('base64')}`,
      }),
    };
    if (config.caFile) this.ca = readFileSync(config.caFile);
  }

  private async request(path: string, init?: RequestInit) {
    try {
      return await fetch(`${this.config.url}${path}`, {
        ...init,
        headers: this.headers,
        signal: AbortSignal.timeout(10_000),
        ...(this.ca && { tls: { ca: this.ca } }),
      });
    } catch (err) {
      throw new Error(
        `schema registry ${this.config.url}: ${err instanceof Error ? err.message : String(err)}`,
        { cause: err },
      );
    }
  }

  // The schema's id: a new version if the subject allows it (the registry checks
  // compatibility with the versions before), the existing id if it's already there.
  async register(subject: string, schema: avro.Schema): Promise<number> {
    const res = await this.request(
      `/subjects/${encodeURIComponent(subject)}/versions`,
      {
        method: 'POST',
        body: JSON.stringify({ schema: JSON.stringify(schema) }),
      },
    );
    const body = (await res.json().catch(() => ({}))) as {
      id?: number;
      message?: string;
    };
    if (!res.ok || typeof body.id !== 'number')
      throw new Error(
        `schema registry refused ${subject}: ${res.status} ${body.message ?? ''}`.trim(),
      );
    return body.id;
  }

  // null for an id the registry doesn't know (the message can't be read).
  schema(id: number): Promise<string | null> {
    let found = this.byId.get(id);
    if (!found) {
      found = (async () => {
        const res = await this.request(`/schemas/ids/${id}`);
        if (res.status === 404) return null;
        if (!res.ok)
          throw new Error(`schema registry: schema ${id}: ${res.status}`);
        return ((await res.json()) as { schema: string }).schema;
      })();
      // Only answers are kept: an error is asked again next time.
      found.catch(() => this.byId.delete(id));
      this.byId.set(id, found);
    }
    return found;
  }
}

// A new object each time: avsc keeps the names it has seen in the options it's given.
const typeOptions = () => ({ omitRecordMethods: true });

export type Registry = Pick<SchemaRegistry, 'register' | 'schema'>;

export class AvroCodec<T> implements Codec<T> {
  private readonly type: avro.Type;
  private id?: Promise<number>;
  private readonly resolvers = new Map<number, avro.Resolver | null>();
  private readonly json = new JsonCodec<T>();

  constructor(
    private readonly registry: Registry,
    private readonly subject: string,
    schema: avro.Schema,
  ) {
    this.type = avro.Type.forSchema(schema, typeOptions());
  }

  // Registered on first use, so the registry being down doesn't stop startup: a send
  // fails and is retried like one to a broker that is down.
  private schemaId() {
    if (!this.id) {
      this.id = this.registry.register(this.subject, this.type.schema());
      this.id.catch(() => (this.id = undefined));
    }
    return this.id;
  }

  async encode(value: T) {
    const id = await this.schemaId();
    const header = Buffer.alloc(5);
    header.writeInt32BE(id, 1);
    return Buffer.concat([header, this.type.toBuffer(value)]);
  }

  // Read with this app's schema, whatever version the writer used (Avro schema
  // resolution: a field the writer added is dropped, one it lacks gets its default).
  // JSON (a first byte of '{', which the wire format never starts with) is read too, so
  // a deployment that switches to the registry loses nothing written before.
  async decode(data: Buffer) {
    if (data[0] === 0x7b) return this.json.decode(data);
    if (data.length < 5 || data[0] !== 0) return null;
    const id = data.readInt32BE(1);
    let resolver = this.resolvers.get(id);
    if (resolver === undefined) {
      const writer = await this.registry.schema(id);
      try {
        resolver = writer
          ? this.type.createResolver(
              avro.Type.forSchema(
                JSON.parse(writer) as avro.Schema,
                typeOptions(),
              ),
            )
          : null;
      } catch {
        resolver = null; // a schema this one can't read
      }
      this.resolvers.set(id, resolver);
    }
    if (!resolver) return null;
    try {
      return this.type.fromBuffer(data.subarray(5), resolver) as T;
    } catch {
      return null;
    }
  }
}

// One codec per topic: Avro under the topic's subject (<topic>-value) with a registry,
// JSON without.
export function codecFor<T>(
  config: KafkaConfig,
  topic: string,
  schema: avro.Schema,
  registry: Registry | undefined = config.schemaRegistry &&
    new SchemaRegistry(config.schemaRegistry),
): Codec<T> {
  return registry
    ? new AvroCodec<T>(registry, `${topic}-value`, schema)
    : new JsonCodec<T>();
}
