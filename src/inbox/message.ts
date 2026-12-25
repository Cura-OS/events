import { createHash } from 'node:crypto';
import { problem, UUID } from '../outbox/fields';
import type { EventDefinition } from '../outbox/define-event';

/** A message as Kafka hands it over. */
export interface KafkaRecord {
  readonly topic: string;
  readonly partition: number;
  readonly offset: string;
  readonly key: Uint8Array | null;
  readonly value: Uint8Array | null;
  readonly headers: Readonly<Record<string, unknown>>;
}

/** A message as it waits: bytes as base64, so that no message can be one the database does not take. */
export interface StoredRecord {
  readonly topic: string;
  readonly partition: number;
  readonly offset: string;
  readonly orderKey: string;
  readonly raw: string;
  readonly fingerprint: string;
}

export interface ReceivedEvent {
  readonly eventId: string;
  readonly tenantId: string;
  readonly type: string;
  readonly correlationId: string;
  readonly occurredAt: Date;
  readonly value: Readonly<Record<string, unknown>>;
}

interface Raw {
  readonly key: string | null;
  readonly value: string | null;
  readonly headers: Readonly<Record<string, string>>;
}

const HEADERS = ['event_id', 'tenant_id', 'event_type', 'correlation_id', 'occurred_at'] as const;
const PLAIN_KEY = /^[A-Za-z0-9:._-]{1,200}$/;
const INSTANT = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/;
const hash = (text: string): string => createHash('sha256').update(text).digest('hex');
const base64 = (bytes: Uint8Array): string => Buffer.from(bytes).toString('base64');
const utf8 = (encoded: string): string =>
  new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(Buffer.from(encoded, 'base64'));

/** Judges nothing. Whatever Kafka has, waits in its order, and is looked at when its turn comes. */
export function store(record: KafkaRecord): StoredRecord {
  const headers = Object.fromEntries(
    HEADERS.flatMap((name) => {
      const value = record.headers[name];
      if (typeof value === 'string') return [[name, base64(Buffer.from(value))]];
      return value instanceof Uint8Array ? [[name, base64(value)]] : [];
    }),
  );
  const raw = JSON.stringify({
    key: record.key === null ? null : base64(record.key),
    value: record.value === null ? null : base64(record.value),
    headers,
  } satisfies Raw);
  const key = record.key === null ? '' : Buffer.from(record.key).toString('latin1');
  return {
    topic: record.topic,
    partition: record.partition,
    offset: record.offset,
    orderKey: PLAIN_KEY.test(key) ? key : `sha256:${hash(key)}`,
    raw,
    fingerprint: hash(JSON.stringify([record.topic, record.partition, record.offset, raw])),
  };
}

export type Reading =
  | { readonly event: ReceivedEvent; readonly definition: EventDefinition }
  /** Why it can never work. A code, never a value. */
  | { readonly refused: string; readonly definition?: EventDefinition };

/** The one place that says whether a message is what its kind declares. */
export function read(
  topic: string,
  stored: string,
  definitionOf: (type: string) => EventDefinition | undefined,
): Reading {
  const raw = JSON.parse(stored) as Raw;
  let headers: Partial<Record<(typeof HEADERS)[number], string>>;
  try {
    headers = Object.fromEntries(Object.entries(raw.headers).map(([name, value]) => [name, utf8(value)]));
  } catch {
    return { refused: 'header_unreadable' };
  }
  const definition = definitionOf(headers.event_type ?? '');
  if (!definition) return { refused: 'type_unknown' };
  const refuse = (refused: string): Reading => ({ refused, definition });
  if (definition.topic !== topic) return refuse('topic_wrong');
  const { event_id: eventId, tenant_id: tenantId, correlation_id: correlationId, occurred_at: at } = headers;
  if (!eventId || !tenantId || !correlationId || ![eventId, tenantId, correlationId].every((id) => UUID.test(id))) {
    return refuse('header_wrong');
  }
  const occurredAt = new Date(at ?? '');
  if (!INSTANT.test(at ?? '') || Number.isNaN(occurredAt.getTime())) return refuse('header_wrong');
  let value: unknown;
  let key: string;
  try {
    value = JSON.parse(utf8(raw.value ?? ''));
    key = utf8(raw.key ?? '');
  } catch {
    return refuse('value_unreadable');
  }
  if (problem(definition.fields, value) !== undefined) return refuse('value_wrong');
  const fields = value as Readonly<Record<string, unknown>>;
  if (Object.hasOwn(fields, 'tenant_id') && fields.tenant_id !== tenantId) return refuse('tenant_differs');
  if (key !== (definition.key === 'tenant' ? tenantId : fields[definition.key])) {
    return refuse(definition.key === 'tenant' ? 'tenant_differs' : 'key_wrong');
  }
  return {
    definition,
    event: { eventId, tenantId, type: definition.type, correlationId, occurredAt, value: fields },
  };
}
