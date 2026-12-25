/* oxlint-disable curaos/no-raw-db-client, eslint/no-await-in-loop -- makes its own local database and accounts, one statement after the other */
import { randomBytes } from 'node:crypto';
import { drizzle } from 'drizzle-orm/node-postgres';
import { Client, Pool } from 'pg';
import {
  code,
  count,
  createOutboxTableSql,
  defineEvent,
  EventCatalog,
  instant,
  list,
  outboxGrantsSql,
  uuid,
  type SqlExecutor,
} from '../../src/outbox';

export const DATABASE = process.env.CURAOS_EVENTS_TEST_DATABASE_URL;
export const BROKERS = process.env.CURAOS_EVENTS_TEST_KAFKA_BROKERS;
if (process.env.CI === 'true' && (!DATABASE || !BROKERS)) {
  throw new Error('CI has to set CURAOS_EVENTS_TEST_DATABASE_URL and CURAOS_EVENTS_TEST_KAFKA_BROKERS');
}
const LOCAL = new Set(['localhost', '127.0.0.1', '[::1]']);

export const TOPIC = process.env.CURAOS_EVENTS_TEST_TOPIC ?? 'curaos.test.events.v1';
const base = { topic: TOPIC, person: false } as const;
export const orderMoved = defineEvent(
  'curaos.order.moved.v1',
  { ...base, key: 'order_id', ignoreInRepeat: ['moved_at'] },
  { order_id: uuid(), state: code(['open', 'done']), step: count(), moved_at: instant() },
);
export const sealed = defineEvent('curaos.audit.sealed.v1', { ...base, key: 'tenant' }, { seal_id: uuid(), step: count() });
export const viewed = defineEvent(
  'curaos.order.viewed.v1',
  { ...base, key: 'order_id', whenRefused: { skip: 'a missed view harms no later one' } },
  { order_id: uuid(), step: count(), more: list(uuid()) },
);
export const catalog = new EventCatalog([orderMoved, sealed, viewed]);

export interface TestDatabase {
  readonly owner: Client;
  readonly serviceUrl: string;
  readonly senderUrl: string;
  open(url: string): { readonly db: SqlExecutor; readonly pool: Pool };
  as<T>(tenant: string, work: (tx: SqlExecutor) => Promise<T>): Promise<T>;
  drop(): Promise<void>;
}

/** A database of its own with the table and the two accounts of the block. */
export async function createDatabase(tableSql = createOutboxTableSql('svc')): Promise<TestDatabase> {
  const admin = new URL(DATABASE!);
  if (!LOCAL.has(admin.hostname) && !(process.env.CI === 'true' && admin.hostname === 'postgres')) {
    throw new Error('these tests only run against a local disposable database');
  }
  const name = `events_${randomBytes(5).toString('hex')}`;
  const root = new Client({ connectionString: admin.href });
  await root.connect();
  await root.query(`CREATE DATABASE ${name}`);
  for (const role of [`${name}_app`, `${name}_sender`]) {
    await root.query(`CREATE ROLE ${role} LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD 'test'`);
  }
  const own = new URL(admin.href);
  own.pathname = `/${name}`;
  const owner = new Client({ connectionString: own.href });
  await owner.connect();
  await owner.query('CREATE SCHEMA svc');
  await owner.query('CREATE TABLE svc.orders (id uuid PRIMARY KEY)');
  await owner.query(tableSql);
  await owner.query(outboxGrantsSql('svc', `${name}_app`, `${name}_sender`));
  await owner.query(`GRANT SELECT, INSERT ON svc.orders TO ${name}_app`);
  const urlOf = (role: string): string => {
    const url = new URL(own.href);
    url.username = role;
    url.password = 'test';
    return url.href;
  };
  const pools: Pool[] = [];
  const open = (url: string) => {
    const pool = new Pool({ connectionString: url, max: 20 });
    pool.on('error', () => undefined);
    pool.on('connect', (client) => client.on('error', () => undefined));
    pools.push(pool);
    return { db: drizzle(pool) as unknown as SqlExecutor, pool };
  };
  const service = open(urlOf(`${name}_app`));
  return {
    owner,
    serviceUrl: urlOf(`${name}_app`),
    senderUrl: urlOf(`${name}_sender`),
    open,
    as: (tenant, work) => inTenant(service.db, tenant, work),
    async drop() {
      await Promise.all(pools.map((pool) => pool.end()));
      await owner.end();
      await root.query(`DROP DATABASE ${name} WITH (FORCE)`);
      for (const role of [`${name}_app`, `${name}_sender`]) await root.query(`DROP ROLE ${role}`);
      await root.end();
    },
  };
}

export async function inTenant<T>(
  db: SqlExecutor,
  tenant: string,
  work: (tx: SqlExecutor) => Promise<T>,
): Promise<T> {
  const { sql } = await import('drizzle-orm');
  return db.transaction!(async (tx) => {
    await tx.execute(sql`SELECT set_config('app.tenant_id', ${tenant}, true)`);
    return work(tx);
  });
}
