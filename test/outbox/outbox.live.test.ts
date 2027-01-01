/* oxlint-disable eslint/no-await-in-loop -- the order of the steps is what these tests are about, and they wait in loops */
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { sql } from 'drizzle-orm';
import { Kafka, logLevel, type Consumer } from 'kafkajs';
import {
  KafkaMessageSender,
  Outbox,
  OutboxSender,
  startOutboxSender,
  upgradeOutboxTableSql,
  type MessageSender,
  type NewOutboxEvent,
  type OutboxSenderOptions,
} from '../../src/outbox';
import {
  BROKERS,
  catalog,
  createDatabase,
  DATABASE,
  inTenant,
  orderMoved,
  sealed,
  TOPIC,
  viewed,
  type TestDatabase,
} from './setup';

const real = (): MessageSender => new KafkaMessageSender({ brokers: [BROKERS!], clientId: 'test' });
interface Received {
  readonly key: string;
  readonly value: Record<string, unknown>;
  readonly headers: Record<string, string>;
}

describe.skipIf(!DATABASE || !BROKERS)('the event block on Postgres and Kafka', () => {
  const kafka = new Kafka({ brokers: [BROKERS ?? 'none'], clientId: 'test', logLevel: logLevel.NOTHING });
  const received: Received[] = [];
  const said: string[] = [];
  const logger = { error: (line: string) => void said.push(line) };
  let consumer: Consumer;
  let database: TestDatabase;
  let outbox: Outbox;
  let tenant: string;
  const senders: OutboxSender[] = [];

  beforeAll(async () => {
    const admin = kafka.admin();
    await admin.connect();
    const topics = [TOPIC, 'curaos.test.small.v1'];
    await admin.createTopics({
      waitForLeaders: true,
      topics: topics.map((topic) => ({
        topic,
        numPartitions: 3,
        ...(topic === TOPIC ? {} : { configEntries: [{ name: 'max.message.bytes', value: '600' }] }),
      })),
    });
    await admin.disconnect();
    consumer = kafka.consumer({ groupId: randomUUID() });
    await consumer.connect();
    await consumer.subscribe({ topics, fromBeginning: false });
    const joined = new Promise<void>((resolve) => consumer.on('consumer.group_join', () => resolve()));
    await consumer.run({
      eachMessage: async ({ message }) => {
        received.push({
          key: String(message.key),
          value: JSON.parse(String(message.value)) as Record<string, unknown>,
          headers: Object.fromEntries(
            Object.entries(message.headers ?? {}).map(([name, value]) => [name, String(value)]),
          ),
        });
      },
    });
    await joined;
  }, 30_000);
  afterAll(async () => {
    await consumer?.disconnect();
  });
  beforeEach(async () => {
    database = await createDatabase();
    outbox = new Outbox('svc', catalog);
    tenant = randomUUID();
    said.length = 0;
  });
  afterEach(async () => {
    await Promise.all(senders.splice(0).map((each) => each.stop()));
    await database.drop();
  });

  function sender(messages: MessageSender = real(), options: OutboxSenderOptions = {}): OutboxSender {
    const made = new OutboxSender(database.open(database.senderUrl).db, 'svc', catalog, messages, { logger, ...options });
    senders.push(made);
    return made;
  }
  const event = (value: Record<string, unknown>, over: Partial<NewOutboxEvent> = {}): NewOutboxEvent => ({
    tenantId: tenant,
    value,
    once: [randomUUID()],
    correlationId: randomUUID(),
    occurredAt: new Date(),
    ...over,
  });
  const moved = (order: string, step: number, over?: Partial<NewOutboxEvent>) =>
    event({ order_id: order, state: 'open', step, moved_at: new Date().toISOString() }, over);
  const add = (order: string, step: number, over?: Partial<NewOutboxEvent>) =>
    database.as(tenant, (tx) => outbox.on(tx).enqueue(orderMoved, moved(order, step, over)));
  async function arrived(keys: readonly string[], many: number, ms = 10_000): Promise<readonly Received[]> {
    const until = Date.now() + ms;
    const own = (): Received[] => received.filter((each) => keys.includes(each.key));
    while (own().length < many && Date.now() < until) await Bun.sleep(20);
    return own();
  }
  const rows = async (columns: string) =>
    (await database.owner.query(`SELECT ${columns} FROM svc.domain_outbox ORDER BY seq`)).rows as Record<string, unknown>[];

  test('an event is there exactly when the rest is, and arrives with its headers', async () => {
    const order = randomUUID();
    await expect(
      database.as(tenant, async (tx) => {
        await outbox.on(tx).enqueue(orderMoved, moved(order, 1));
        throw new Error('the caller gives up');
      }),
    ).rejects.toThrow('gives up');
    const correlationId = randomUUID();
    const { eventId } = await database.as(tenant, async (tx) => {
      await tx.execute(sql`INSERT INTO svc.orders VALUES (${order}::uuid)`);
      return outbox.on(tx).enqueue(orderMoved, moved(order, 2, { correlationId }));
    });
    expect(await sender().sendAll()).toBe(1);
    const [message, ...more] = await arrived([order], 1);
    expect(more).toEqual([]);
    expect(message).toMatchObject({
      value: { order_id: order, step: 2 },
      headers: { event_id: eventId, tenant_id: tenant, event_type: orderMoved.type, correlation_id: correlationId },
    });
    expect(Number.isNaN(Date.parse(message!.headers.occurred_at!))).toBe(false);
    expect((await rows('status'))[0]).toEqual({ status: 'published' });
  });

  test('without a transaction there is no event', async () => {
    const { db, pool } = database.open(database.serviceUrl);
    await expect(outbox.on(db).enqueue(orderMoved, moved(randomUUID(), 1))).rejects.toThrow();
    const client = await pool.connect();
    await client.query("SELECT set_config('app.tenant_id', $1, false)", [tenant]);
    const { drizzle } = await import('drizzle-orm/node-postgres');
    await expect(
      outbox.on(drizzle(client) as never).enqueue(orderMoved, moved(randomUUID(), 1)),
    ).rejects.toThrow('there is none');
    client.release(true);
    expect(await rows('id')).toEqual([]);
  });

  test('copies, one of them killed: every key in order, nothing missing, repeats have the same number', async () => {
    const orders = Array.from({ length: 12 }, () => randomUUID());
    await Promise.all(
      orders.map(async (order) => {
        for (let step = 1; step <= 15; step += 1) await add(order, step);
      }),
    );
    const start = () =>
      Bun.spawn([process.execPath, join(import.meta.dir, 'copy.ts'), database.senderUrl], { stdout: 'pipe', stderr: 'inherit' });
    const [killed, other] = [start(), start()];
    while ((await rows("count(*) FILTER (WHERE status = 'published') AS n, 1 AS seq").catch(() => [{ n: '0' }]))[0]?.n === '0') {
      await Bun.sleep(5);
    }
    killed.kill(9);
    await Promise.all([killed.exited, other.exited]);
    const left = sender(real(), { leaseMs: 1_500 });
    const until = Date.now() + 8_000;
    while ((await left.health()).oldestWaitingSeconds !== null && Date.now() < until) {
      await left.sendAll();
      await Bun.sleep(100);
    }
    await arrived(orders, 12 * 15);
    await Bun.sleep(200);
    for (const order of orders) {
      const own = received.filter((each) => each.key === order);
      const once = own.filter((each, index) => own.findIndex((one) => one.headers.event_id === each.headers.event_id) === index);
      expect(once.map((each) => each.value.step)).toEqual(Array.from({ length: 15 }, (_, i) => i + 1));
    }
  }, 40_000);

  test('two writers of one key: the numbers come in the order of the commits', async () => {
    const order = randomUUID();
    let commit!: () => void;
    const held = new Promise<void>((resolve) => (commit = resolve));
    const first = database.as(tenant, async (tx) => {
      await outbox.on(tx).enqueue(orderMoved, moved(order, 1));
      await held;
    });
    await Bun.sleep(100);
    const second = add(order, 2);
    await Bun.sleep(100);
    expect(await sender().sendAll()).toBe(0);
    commit();
    await Promise.all([first, second]);
    await sender().sendAll();
    expect((await arrived([order], 2)).map((each) => each.value.step)).toEqual([1, 2]);
  });

  test('Kafka is away: writing goes on, nothing is lost, the order holds, and it is seen', async () => {
    const [order, messages] = [randomUUID(), real()];
    let away = true;
    const flaky: MessageSender = {
      send: async (message) => {
        if (away) throw Object.assign(new Error(`cannot send ${message.value}`), { name: 'KafkaJSConnectionError' });
        await messages.send(message);
      },
      close: () => messages.close(),
    };
    const own = sender(flaky);
    for (const step of [1, 2, 3]) await add(order, step);
    expect(await own.sendAll()).toBe(0);
    expect((await own.health()).oldestWaitingSeconds).toBeGreaterThan(0);
    expect((await own.health()).lastGoodRound).toBeNull();
    expect(await rows('status, held, failure_code, retry_count')).toEqual([
      { status: 'pending', held: false, failure_code: 'KafkaJSConnectionError', retry_count: 1 },
      { status: 'pending', held: false, failure_code: null, retry_count: 0 },
      { status: 'pending', held: false, failure_code: null, retry_count: 0 },
    ]);
    await add(order, 4);
    away = false;
    await Bun.sleep(1_050);
    expect(await own.sendAll()).toBe(4);
    expect((await arrived([order], 4)).map((each) => each.value.step)).toEqual([1, 2, 3, 4]);
    expect((await own.health()).oldestWaitingSeconds).toBeNull();
    expect((await own.health()).lastGoodRound).not.toBeNull();
  });

  test('the alarm rings by itself while events wait too long', async () => {
    const away: MessageSender = { send: () => Promise.reject(new Error('x')), close: async () => undefined };
    const own = sender(away, { intervalMs: 20, alarmEveryMs: 30, alarmAfterSeconds: 100 });
    await add(randomUUID(), 1);
    own.start();
    await Bun.sleep(200);
    expect(said.join()).not.toContain('ALARM');
    await database.owner.query("UPDATE svc.domain_outbox SET created_at = now() - interval '200 seconds'");
    const end = Date.now() + 5_000;
    while (!said.join().includes('ALARM') && Date.now() < end) await Bun.sleep(20);
    expect(said.find((line) => line.includes('ALARM'))).toMatch(/^\[outbox\] svc: ALARM, the oldest message waits for 20\d seconds$/);
  });

  test('a copy that was too slow does not free the next message while another copy sends this one again', async () => {
    const order = randomUUID();
    await add(order, 1);
    await add(order, 2);
    const ends: (() => void)[] = [];
    const slow: MessageSender = {
      send: () => new Promise<void>((resolve) => ends.push(resolve)),
      close: async () => undefined,
    };
    const [one, two] = [sender(slow, { leaseMs: 200 }), sender(slow, { leaseMs: 5_000 })];
    // The first copy gives up when its time is over. What it hears later must change nothing.
    const first = one.sendAll().catch((error: Error) => error.name);
    await Bun.sleep(300);
    const second = two.sendAll();
    await Bun.sleep(100);
    expect(ends).toHaveLength(2);
    ends[0]!();
    await Bun.sleep(100);
    expect((await rows('status')).map((row) => row.status)).toEqual(['pending', 'pending']);
    ends[1]!();
    await Bun.sleep(100);
    expect((await rows('status'))[0]?.status).toBe('published');
    while ((await rows('status'))[1]?.status !== 'published') {
      ends.at(-1)!();
      await Bun.sleep(20);
    }
    await second;
    expect(await first).toBe('TooSlowError');
  });

  test('one message that nobody ever answers does not hold up the others, nor the end of the service', async () => {
    const went: string[] = [];
    let hangs = true;
    const messages: MessageSender = {
      send: async ({ key }) => {
        if (hangs) return new Promise<void>(() => undefined);
        went.push(key);
      },
      close: async () => undefined,
    };
    const own = sender(messages, { leaseMs: 300, intervalMs: 20 });
    const [stuck, later] = [randomUUID(), randomUUID()];
    await add(stuck, 1);
    own.start();
    await Bun.sleep(150);
    hangs = false;
    await add(later, 1);
    const end = Date.now() + 5_000;
    while (went.length < 2 && Date.now() < end) await Bun.sleep(20);
    expect(went.toSorted()).toEqual([stuck, later].toSorted());
    expect(said.join()).toContain('TooSlowError');
    hangs = true;
    await add(randomUUID(), 1);
    await Bun.sleep(100);
    const before = Date.now();
    await own.stop();
    expect(Date.now() - before).toBeLessThan(10_000);
  }, 30_000);

  test('a broker nobody answers at and a topic that does not exist: both wait, nothing is set aside', async () => {
    await add(randomUUID(), 1);
    const nowhere = sender(new KafkaMessageSender({ brokers: ['127.0.0.1:1'], clientId: 'test' }));
    expect(await nowhere.sendAll()).toBe(0);
    await database.owner.query("UPDATE svc.domain_outbox SET topic = 'curaos.test.missing.v1', scheduled_at = now()");
    expect(await sender().sendAll()).toBe(0);
    const [row] = await rows('status, held, failure_code');
    expect([row?.status, row?.held]).toEqual(['pending', false]);
    expect(String(row?.failure_code)).toMatch(/unknown_topic|KafkaJS/i);
  }, 30_000);

  test('Kafka refuses a message for good: hold stops its key only, skip lets the next one go, both can go later', async () => {
    const [held, skipped, other] = [randomUUID(), randomUUID(), randomUUID()];
    const large = Array.from({ length: 20 }, () => randomUUID());
    const view = (step: number, more: readonly string[] = []) =>
      database.as(tenant, (tx) => outbox.on(tx).enqueue(viewed, event({ order_id: skipped, step, more })));
    await add(held, 1);
    await view(1, large);
    await database.owner.query("UPDATE svc.domain_outbox SET value = rpad(value, 1000) WHERE event_kind = $1", [orderMoved.type]);
    await add(held, 2);
    await view(2);
    // All of them in the topic that takes only small messages: the order holds within one topic.
    await database.owner.query("UPDATE svc.domain_outbox SET topic = 'curaos.test.small.v1'");
    await add(other, 1);
    const own = sender();
    while ((await own.sendAll()) > 0);
    await own.sendAll();
    expect((await arrived([other, skipped], 2)).map((each) => [each.key, each.value.step]).toSorted()).toEqual(
      [[other, 1], [skipped, 2]].toSorted(),
    );
    expect(await own.health()).toMatchObject({ held: 1, setAside: 1 });
    expect(said.filter((line) => line.includes('refused for good'))).toHaveLength(2);

    await database.owner.query('UPDATE svc.domain_outbox SET topic = $1', [TOPIC]);
    const waiting = await rows("id, status = 'failed' OR held AS stopped");
    for (const row of waiting.filter((each) => each.stopped)) {
      expect(await own.resend(String(row.id), 'mo')).toBe(true);
    }
    expect(await own.resend(randomUUID(), 'mo')).toBe(false);
    await own.sendAll();
    expect((await arrived([held], 2)).map((each) => each.value.step)).toEqual([1, 2]);
    expect((await arrived([skipped], 2)).map((each) => each.value.step)).toEqual([2, 1]);
    expect(received.find((each) => each.key === held)?.headers.event_id).toBe(String(waiting[0]?.id));
  }, 30_000);

  test('the same event again: equal, other content, first one counts, another tenant', async () => {
    const [order, once] = [randomUUID(), [randomUUID()]];
    const first = await add(order, 1, { once });
    expect(await add(order, 1, { once })).toEqual({ eventId: first.eventId, repeated: true });
    await expect(add(order, 2, { once })).rejects.toThrow('already with other content');
    expect(await add(order, 2, { once, repeat: 'first' })).toEqual({ eventId: first.eventId, repeated: true });
    const elsewhere = randomUUID();
    const there = await database.as(elsewhere, (tx) =>
      outbox.on(tx).enqueue(orderMoved, { ...moved(order, 1, { once }), tenantId: elsewhere }),
    );
    expect(there.repeated).toBe(false);
    expect(await rows('id')).toHaveLength(2);
  });

  test('an envelope goes out letter by letter, with the number it carries', async () => {
    const eventId = randomUUID();
    const text = JSON.stringify({ step: 7, seal_id: randomUUID() });
    await database.as(tenant, (tx) => outbox.on(tx).enqueue(sealed, event({}, { value: undefined, text, eventId })));
    expect((await rows('value, id'))[0]).toEqual({ value: text, id: eventId });
  });

  test('a flood of one kind does not hold up another', async () => {
    await database.owner.query(
      `INSERT INTO svc.domain_outbox (id, tenant_id, topic, message_key, headers, idempotency_key, value, event_kind)
       SELECT gen_random_uuid(), $1, $2, gen_random_uuid()::text, '{}', n::text, '{}', $3 FROM generate_series(1, 5000) n`,
      [tenant, TOPIC, orderMoved.type],
    );
    await database.as(tenant, (tx) => outbox.on(tx).enqueue(sealed, event({ seal_id: randomUUID(), step: 1 })));
    const order: string[] = [];
    const quick: MessageSender = {
      send: async (message) => {
        order.push(message.headers.event_type ?? 'flood');
        if (order.length === 20) throw new Error('enough');
      },
      close: async () => undefined,
    };
    await sender(quick, { batch: 20 }).sendAll();
    expect(order).toContain(sealed.type);
  });

  test('no way to bring a word in: value, text, keys, numbers, and the error does not repeat it', async () => {
    const word = 'Jane Doe';
    const good = moved(randomUUID(), 1);
    const text = JSON.stringify(good.value);
    const tries: Partial<NewOutboxEvent>[] = [
      { value: { ...good.value, state: word } },
      { value: { ...good.value, [word]: 1 } },
      { value: { ...good.value, step: 4_915_112_345_678 } },
      { value: undefined, text: text.replace('"state":"open"', `"state":"${word}","state":"open"`) },
      { value: undefined, text: `${text} ` },
      { value: undefined, text: word },
      { value: undefined },
      { text },
      { once: [word] },
      { once: ['Jane-Doe-overdose'] },
      { once: ['4915112345678'] },
      { once: [4_915_112_345_678] },
      { once: [`Jane:${randomUUID()}`] },
      { once: [{ field: 'Jane' }] },
      { value: new (class {
          constructor(readonly inner: Record<string, unknown>) {
            Object.assign(this, inner);
            Object.defineProperty(this, 'inner', { enumerable: false });
          }
          toJSON() {
            return { ...this.inner, note: 'Jane Doe overdose' };
          }
        })({ ...good.value }) as unknown as Record<string, unknown> },
      { once: [] },
      { correlationId: word },
      { eventId: word },
      { tenantId: word },
      { occurredAt: new Date(word) },
    ];
    for (const change of tries) {
      const error = await database
        .as(tenant, (tx) => outbox.on(tx).enqueue(orderMoved, { ...good, ...change }))
        .then(() => new Error('it was taken'), (refused: Error) => refused);
      expect([Object.keys(change), error.name]).toEqual([Object.keys(change), 'EventRefusedError']);
      expect(error.message).not.toMatch(/Jane|4915/);
    }
    const small = new Outbox('svc', catalog, 300);
    await expect(database.as(tenant, (tx) => small.on(tx).enqueue(orderMoved, good))).rejects.toThrow('too large');
    expect(await rows('id')).toEqual([]);
    const foreign = { ...orderMoved };
    await expect(database.as(tenant, (tx) => outbox.on(tx).enqueue(foreign, good))).rejects.toThrow('not in the catalog');
    const plain = await database.as(tenant, (tx) =>
      outbox.on(tx).enqueue(orderMoved, { ...good, once: [{ field: 'order_id' }, { field: 'state' }, 3, good.occurredAt.toISOString()] }),
    );
    expect((await rows('idempotency_key'))[0]).toEqual({
      idempotency_key: `${orderMoved.type}:${String(good.value?.order_id)}:open:3:${good.occurredAt.toISOString()}`,
    });
    expect(plain.repeated).toBe(false);
  });

  test('a value that Kafka refuses stands in no log line and in no column of the failure', async () => {
    await add(randomUUID(), 1);
    const loud: MessageSender = {
      send: async (message) => {
        throw new Error(`KafkaJSProtocolError ${message.value} Jane Doe`);
      },
      close: async () => undefined,
    };
    await sender(loud).sendAll();
    expect((await rows('failure_code'))[0]).toEqual({ failure_code: 'no_answer' });
    expect(said.join()).not.toMatch(/Jane|order_id/);
  });

  test('the two accounts: each can do its part and nothing else', async () => {
    await add(randomUUID(), 1);
    const run = async (url: string, statement: string): Promise<unknown> => {
      const { db } = database.open(url);
      return inTenant(db, tenant, async (tx) => tx.execute(sql.raw(statement)));
    };
    for (const statement of [
      "UPDATE svc.domain_outbox SET status = 'published'",
      'DELETE FROM svc.domain_outbox',
      'TRUNCATE svc.domain_outbox',
    ]) {
      await expect(run(database.serviceUrl, statement)).rejects.toThrow();
    }
    for (const statement of [
      "UPDATE svc.domain_outbox SET value = '{}'",
      'DELETE FROM svc.domain_outbox',
      `INSERT INTO svc.domain_outbox (id, tenant_id, topic, message_key, headers, idempotency_key) VALUES (gen_random_uuid(), '${tenant}', 't', 'k', '{}', 'i')`,
      'SELECT * FROM svc.orders',
    ]) {
      await expect(run(database.senderUrl, statement)).rejects.toThrow();
    }
    await expect(sender().assertAccount()).resolves.toBeUndefined();
    const account = new URL(database.senderUrl).username;
    for (const column of ['value', 'topic', 'message_key', 'headers', 'tenant_id']) {
      await database.owner.query(`GRANT UPDATE (${column}) ON svc.domain_outbox TO ${account}`);
      await expect(sender().assertAccount()).rejects.toThrow('may change what an event says');
      await database.owner.query(`REVOKE UPDATE (${column}) ON svc.domain_outbox FROM ${account}`);
    }
    await expect(sender().assertAccount()).resolves.toBeUndefined();
  });

  test('the service does not start when it could not send, and says why', async () => {
    const start = (env: Record<string, string | undefined>) =>
      startOutboxSender({
        env,
        schema: 'svc',
        clientId: 'test',
        catalog,
        options: { logger },
        connect: (url) => {
          const { db } = database.open(url);
          return { db, close: async () => undefined };
        },
      });
    const kafkaEnv = { KAFKA_BROKERS: BROKERS, KAFKA_USERNAME: 'u', KAFKA_PASSWORD: 'secret-word', KAFKA_CA: 'c' };
    const cases: [Record<string, string | undefined>, string][] = [
      [{}, 'OUTBOX_SENDER_DATABASE_URL is missing'],
      [{ OUTBOX_SENDER_DATABASE_URL: database.senderUrl }, 'missing: KAFKA_BROKERS, KAFKA_USERNAME, KAFKA_PASSWORD, KAFKA_CA'],
      [{ OUTBOX_SENDER_DATABASE_URL: database.senderUrl, ...kafkaEnv, KAFKA_CA: ' ' }, 'missing: KAFKA_CA'],
      [{ OUTBOX_SENDER_DATABASE_URL: database.serviceUrl, ...kafkaEnv }, 'no row rule'],
      [{ OUTBOX_SENDER_DATABASE_URL: DATABASE, ...kafkaEnv }, 'no table domain_outbox'],
      [{ CURAOS_OUTBOX_RELAY: 'debezium' }, 'either poller or off'],
    ];
    for (const [env, why] of cases) {
      const error = await start(env).then(() => new Error('it started'), (refused: Error) => refused);
      expect(error.message).toContain(why);
      expect(error.message).not.toContain('secret-word');
    }
    const superuser = new URL(DATABASE!);
    superuser.pathname = new URL(database.senderUrl).pathname;
    await expect(start({ OUTBOX_SENDER_DATABASE_URL: superuser.href, ...kafkaEnv })).rejects.toThrow('superuser');
    await database.owner.query('DROP POLICY sender ON svc.domain_outbox');
    await expect(start({ OUTBOX_SENDER_DATABASE_URL: database.senderUrl, ...kafkaEnv })).rejects.toThrow('no row rule');
    const off = await start({ CURAOS_OUTBOX_RELAY: 'off' });
    expect(off.sender).toBeUndefined();
    expect(said.at(-1)).toContain('switched off');
  });

  test('an event nobody declared stays, holds nobody up and is named; a named topic goes out', async () => {
    const key = randomUUID();
    const put = (topic: string, kind: string | null) =>
      database.owner.query(
        `INSERT INTO svc.domain_outbox (id, tenant_id, topic, message_key, headers, idempotency_key, value, event_kind)
         VALUES (gen_random_uuid(), $1, $2, $3, '{}', gen_random_uuid()::text, $4, $5)`,
        [tenant, topic, key, topic, kind],
      );
    await put('svc.unseen.v1', null);
    await put('svc.unknown-kind.v1', 'svc.other.v1');
    await put('svc.looked-at.v1', null);
    await put(TOPIC, orderMoved.type);
    const sent: string[] = [];
    const messages: MessageSender = { send: async (message) => void sent.push(message.value), close: async () => undefined };

    const own = sender(messages, { undeclaredTopics: ['svc.looked-at.v1'] });
    await own.sendAll();
    expect(sent).toEqual(['svc.looked-at.v1', TOPIC]);
    expect(await own.health()).toMatchObject({
      undeclared: ['svc.unknown-kind.v1', 'svc.unseen.v1'], oldestWaitingSeconds: null, held: 0, setAside: 0,
    });

    await database.owner.query(`UPDATE svc.domain_outbox SET value = NULL WHERE topic = 'svc.unseen.v1'`);
    // The empty one stands before the other one of the same tenant and key, but in another topic.
    await sender(messages, { undeclaredTopics: ['svc.unseen.v1', 'svc.unknown-kind.v1'] }).sendAll();
    expect(sent.slice(2)).toEqual(['svc.unknown-kind.v1']);
    expect((await rows('topic, status, held, failure_code')).filter((row) => row.held)).toEqual([
      { topic: 'svc.unseen.v1', status: 'pending', held: true, failure_code: 'no_value' },
    ]);
  });

  test('the table of the generator is changed without losing what waits in it', async () => {
    const old = await createDatabase(`
      CREATE TABLE svc.domain_outbox (
        seq bigint GENERATED ALWAYS AS IDENTITY, id uuid PRIMARY KEY DEFAULT gen_random_uuid(), tenant_id uuid NOT NULL,
        topic text NOT NULL, message_key text NOT NULL, payload jsonb NOT NULL, headers jsonb NOT NULL DEFAULT '{}'::jsonb,
        idempotency_key text NOT NULL, status text NOT NULL DEFAULT 'pending', retry_count integer NOT NULL DEFAULT 0,
        last_error text, scheduled_at timestamptz NOT NULL DEFAULT now(), locked_until timestamptz, claim_id uuid,
        published_at timestamptz, created_at timestamptz NOT NULL DEFAULT now());
      CREATE UNIQUE INDEX domain_outbox_idempotency_key_unique ON svc.domain_outbox (idempotency_key);
      CREATE POLICY tenant_isolation ON svc.domain_outbox USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);
      INSERT INTO svc.domain_outbox (tenant_id, topic, message_key, payload, idempotency_key)
        VALUES ('${tenant}', '${TOPIC}', 'old', '{"a": 1, "in": {"b": [2]}}', 'old');
      ALTER TABLE svc.domain_outbox ENABLE ROW LEVEL SECURITY; ALTER TABLE svc.domain_outbox FORCE ROW LEVEL SECURITY;
      ${upgradeOutboxTableSql('svc')} ${upgradeOutboxTableSql('svc')}`);
    try {
      const sent: string[] = [];
      const own = new OutboxSender(old.open(old.senderUrl).db, 'svc', catalog, {
        send: async (message) => void sent.push(message.value),
        close: async () => undefined,
      }, { undeclaredTopics: [TOPIC] });
      await own.sendAll();
      expect(sent.map((value) => JSON.parse(value))).toEqual([{ a: 1, in: { b: [2] } }]);
      await inTenant(old.open(old.serviceUrl).db, tenant, (tx) => outbox.on(tx).enqueue(orderMoved, moved(randomUUID(), 1)));
    } finally {
      await old.drop();
    }
  });
});
