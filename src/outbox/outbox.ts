import { createHash, randomUUID } from 'node:crypto';
import { sql, type SQL } from 'drizzle-orm';
import { assertValue, EventCatalog, EventRefusedError, type EventDefinition } from './define-event';
import { count, instant, UUID } from './fields';
import { schemaName } from './schema';

/** What the outbox needs of a drizzle database or transaction, whatever driver is below it. */
export interface SqlExecutor {
  execute(query: SQL): Promise<unknown> | unknown;
  transaction?<T>(work: (tx: SqlExecutor) => Promise<T>): Promise<T>;
}

export interface NewOutboxEvent {
  readonly tenantId: string;
  /** What the event carries, checked against its declaration. Or `text`, for an envelope that is ready. */
  readonly value?: Readonly<Record<string, unknown>>;
  /** Sent letter by letter as given, so a checksum over it stays right. Must be what the library would write. */
  readonly text?: string;
  /**
   * What makes this event the same one when it comes again, at least one: UUIDs, times, small numbers, or
   * fields of the value by their name, which are checked already.
   */
  readonly once: readonly (string | number | { readonly field: string })[];
  /** `equal`, the default: a repeat with other content is an error. `first`: the first one counts. */
  readonly repeat?: 'equal' | 'first';
  readonly correlationId: string;
  readonly occurredAt: Date;
  /** The number an envelope carries itself, so header and envelope never name two. */
  readonly eventId?: string;
}

export interface EnqueuedEvent {
  readonly eventId: string;
  /** True when the event was there already, so nothing was written. */
  readonly repeated: boolean;
}

export interface OutboxTransaction<Db extends SqlExecutor = SqlExecutor> {
  readonly db: Db;
  enqueue(definition: EventDefinition, event: NewOutboxEvent): Promise<EnqueuedEvent>;
}

const SMALL_NUMBER = 100_000;
/** Kafka takes one megabyte by default. The rest is for its own frame. */
export const DEFAULT_MAX_BYTES = 900_000;

export class Outbox {
  private readonly table: SQL;
  private readonly tableName: string;

  constructor(
    schema: string,
    private readonly catalog: EventCatalog,
    private readonly maxBytes = DEFAULT_MAX_BYTES,
  ) {
    this.table = sql`${sql.identifier(schemaName(schema))}.domain_outbox`;
    this.tableName = `${schema}.domain_outbox`;
  }

  /** Runs `work` in a transaction of its own. The event is there exactly when the rest is. */
  transaction<T>(db: SqlExecutor, work: (tx: OutboxTransaction) => Promise<T>): Promise<T> {
    if (!db.transaction) throw new Error('the outbox needs a database that can open a transaction');
    return db.transaction((tx) => work(this.on(tx)));
  }

  /** For a transaction that runs already. A connection without one is refused at the first event. */
  on<Db extends SqlExecutor>(db: Db): OutboxTransaction<Db> {
    return { db, enqueue: (definition, event) => this.enqueue(db, definition, event) };
  }

  private async enqueue(
    db: SqlExecutor,
    definition: EventDefinition,
    event: NewOutboxEvent,
  ): Promise<EnqueuedEvent> {
    const refuse = (what: string): never => {
      throw new EventRefusedError(definition.type, what);
    };
    if (!this.catalog.has(definition)) refuse('it is not in the catalog of this service');
    const { value, text } = contentOf(definition, event);
    for (const [name, id] of Object.entries({
      tenantId: event.tenantId,
      correlationId: event.correlationId,
      ...(event.eventId === undefined ? {} : { eventId: event.eventId }),
    })) {
      if (!UUID.test(id)) refuse(`${name} is no UUID`);
    }
    const once = event.once.map((part) => oncePart(part, value));
    if (once.length === 0 || once.includes(undefined)) {
      refuse('once takes UUIDs, times, small numbers and names of fields');
    }
    if (Number.isNaN(event.occurredAt.getTime())) refuse('occurredAt is no time');

    const eventId = event.eventId ?? randomUUID();
    const messageKey = definition.key === 'tenant' ? event.tenantId : String(value[definition.key]);
    const headers = {
      event_id: eventId,
      tenant_id: event.tenantId,
      event_type: definition.type,
      correlation_id: event.correlationId,
      occurred_at: event.occurredAt.toISOString(),
    };
    if (Buffer.byteLength(text) + Buffer.byteLength(JSON.stringify(headers)) > this.maxBytes) {
      refuse('it is too large');
    }
    const idempotencyKey = [definition.type, ...once].join(':');
    const contentHash = hashOf(value, definition);

    // Two writers of one key wait here for each other, so the numbers of a key come in the order of the commits.
    await db.execute(
      sql`SELECT pg_advisory_xact_lock(hashtext(${this.tableName}), hashtext(${`${event.tenantId}:${messageKey}`}))`,
    );
    // Without a transaction the lock is gone already, and the event would stand without what it tells of.
    const inserted = rowsOf<{ id: string }>(
      await db.execute(sql`
        INSERT INTO ${this.table}
          (id, tenant_id, topic, message_key, headers, idempotency_key, value, content_hash, event_kind)
        SELECT ${eventId}::uuid, ${event.tenantId}::uuid, ${definition.topic}, ${messageKey},
               ${JSON.stringify(headers)}::jsonb, ${idempotencyKey}, ${text}, ${contentHash}, ${definition.type}
        WHERE EXISTS (
          SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND granted
            AND classid = (hashtext(${this.tableName})::bigint & 4294967295)::oid)
        ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
        RETURNING id`),
    );
    if (inserted.length === 1) return { eventId, repeated: false };

    const [known] = rowsOf<{ id: string; content_hash: string | null }>(
      await db.execute(sql`
        SELECT id, content_hash FROM ${this.table}
        WHERE tenant_id = ${event.tenantId}::uuid AND idempotency_key = ${idempotencyKey}`),
    );
    if (!known) {
      throw new Error('an event is written inside the transaction of what it tells of, and there is none');
    }
    if (event.repeat !== 'first' && known.content_hash !== contentHash) {
      refuse('it is there already with other content');
    }
    return { eventId: known.id, repeated: true };
  }
}

function oncePart(
  part: NewOutboxEvent['once'][number],
  value: Readonly<Record<string, unknown>>,
): string | undefined {
  if (typeof part === 'object') {
    const own = Object.hasOwn(value, part.field) ? value[part.field] : undefined;
    return ['string', 'number', 'boolean'].includes(typeof own) ? String(own) : undefined;
  }
  if (typeof part === 'number') {
    return count({ max: SMALL_NUMBER }).valid(part) ? String(part) : undefined;
  }
  return UUID.test(part) || instant().valid(part) ? part : undefined;
}

function contentOf(
  definition: EventDefinition,
  event: NewOutboxEvent,
): { readonly value: Record<string, unknown>; readonly text: string } {
  if ((event.value === undefined) === (event.text === undefined)) {
    throw new EventRefusedError(definition.type, 'it needs either a value or a text');
  }
  // What is sent is a text, so the text is what is checked. An object can say something else about itself
  // (`toJSON`) than its fields show.
  let text: string | undefined;
  let value: unknown;
  try {
    text = event.text ?? JSON.stringify(event.value);
    value = JSON.parse(text);
  } catch {
    throw new EventRefusedError(definition.type, 'it is no JSON');
  }
  assertValue(definition, value);
  // A name twice in one object would hide the first of the two from the check above.
  if (JSON.stringify(value) !== text) {
    throw new EventRefusedError(definition.type, 'its text is not the one this value has');
  }
  return { value: value as Record<string, unknown>, text };
}

function hashOf(value: Readonly<Record<string, unknown>>, definition: EventDefinition): string {
  const kept = Object.fromEntries(
    Object.entries(value).filter(([name]) => !definition.ignoreInRepeat.includes(name)),
  );
  return createHash('sha256')
    .update(`${definition.type}\n${JSON.stringify(sortKeys(kept))}`)
    .digest('hex');
}

function sortKeys(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(sortKeys);
  if (value === null || typeof value !== 'object') return value;
  return Object.fromEntries(
    Object.entries(value)
      .toSorted(([left], [right]) => (left < right ? -1 : 1))
      .map(([name, own]) => [name, sortKeys(own)]),
  );
}

/** postgres-js gives the rows, node-postgres an object around them. */
export function rowsOf<Row>(result: unknown): readonly Row[] {
  if (Array.isArray(result)) return result as Row[];
  const rows = (result as { rows?: unknown } | null)?.rows;
  return Array.isArray(rows) ? (rows as Row[]) : [];
}
