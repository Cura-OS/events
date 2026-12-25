import { randomUUID } from 'node:crypto';
import { sql } from 'drizzle-orm';
import {
  createInboxTablesSql,
  EventReceiver,
  inboxGrantsSql,
  on,
  type EventHandler,
  type EventReceiverOptions,
  type KafkaRecord,
} from '../../src/inbox';
import { createOutboxTableSql, type SqlExecutor } from '../../src/outbox';
import { createDatabase, orderMoved, TOPIC, viewed, type TestDatabase } from '../outbox/setup';

export async function createInboxDatabase(): Promise<TestDatabase> {
  const database = await createDatabase(`${createOutboxTableSql('svc')}${createInboxTablesSql('svc')}
    CREATE TABLE svc.effects (place bigint GENERATED ALWAYS AS IDENTITY, order_id uuid NOT NULL, step integer NOT NULL,
      tenant text NOT NULL, copy text NOT NULL)`);
  const [service, receiver] = [database.serviceUrl, database.senderUrl].map((url) => new URL(url).username);
  await database.owner.query(inboxGrantsSql('svc', service!, receiver!));
  await database.owner.query(`GRANT SELECT, INSERT ON svc.effects TO ${service!}`);
  return database;
}

export const effect =
  (copy: string): EventHandler['handle'] =>
  async (event, tx) => {
    await tx.execute(sql`
      INSERT INTO svc.effects (order_id, step, tenant, copy)
      VALUES (${String(event.value.order_id)}::uuid, ${Number(event.value.step)},
              current_setting('app.tenant_id'), ${copy})`);
  };

export function receiverOn(
  database: Pick<TestDatabase, 'senderUrl' | 'serviceUrl' | 'open'>,
  options: Partial<EventReceiverOptions> = {},
): EventReceiver {
  return new EventReceiver({
    consumer: 'svc.orders',
    schema: 'svc',
    receiverDb: database.open(database.senderUrl).db,
    serviceDb: database.open(database.serviceUrl).db,
    handlers: [on(orderMoved, effect('one')), on(viewed, effect('one'))],
    ...options,
  });
}

export interface Fake {
  readonly order?: string;
  readonly step?: number;
  readonly tenant?: string;
  readonly eventId?: string;
  readonly type?: string;
  readonly topic?: string;
  readonly headers?: Readonly<Record<string, string | Uint8Array | undefined>>;
  readonly key?: Uint8Array | string | null;
  readonly value?: Uint8Array | string | null;
  readonly fields?: Readonly<Record<string, unknown>>;
}

let offset = 0;
const bytes = (value: Uint8Array | string | null): Uint8Array | null =>
  typeof value === 'string' ? Buffer.from(value) : value;

/** A message as the sender of the block writes it, with what the test wants to be different. */
export function record(fake: Fake = {}): KafkaRecord {
  const order = fake.order ?? randomUUID();
  const type = fake.type ?? orderMoved.type;
  const fields = {
    order_id: order,
    step: fake.step ?? 1,
    ...(type === viewed.type ? { more: [] } : { state: 'open', moved_at: '2026-12-25T10:00:00.000Z' }),
    ...fake.fields,
  };
  offset += 1;
  return {
    topic: fake.topic ?? TOPIC,
    partition: 0,
    offset: String(offset),
    key: bytes(fake.key === undefined ? order : fake.key),
    value: bytes(fake.value === undefined ? JSON.stringify(fields) : fake.value),
    headers: {
      event_id: fake.eventId ?? randomUUID(),
      tenant_id: fake.tenant ?? randomUUID(),
      event_type: type,
      correlation_id: randomUUID(),
      occurred_at: '2026-12-25T10:00:00.000Z',
      ...fake.headers,
    },
  };
}

/** What the waiting time is for in real life. */
export const letTimePass = (database: TestDatabase): Promise<unknown> =>
  database.owner.query("UPDATE svc.event_inbox SET scheduled_at = now() - interval '1 second', locked_until = NULL");

export const nowhere = (): SqlExecutor => {
  const away = async (): Promise<never> => {
    throw Object.assign(new Error('Jane Doe is not reachable'), { code: 'ECONNREFUSED' });
  };
  return { execute: away, transaction: away };
};
