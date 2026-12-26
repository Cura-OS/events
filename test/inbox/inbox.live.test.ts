/* oxlint-disable eslint/no-await-in-loop -- the order of the steps is what these tests are about, and they wait in loops */
import { afterEach, beforeEach, describe, expect, spyOn, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { metrics, type ObservableCallback } from '@opentelemetry/api';
import { sql } from 'drizzle-orm';
import { Kafka } from 'kafkajs';
import {
  createInboxTablesSql,
  EventReceiver,
  inboxGrantsSql,
  KafkaIntake,
  MessageRefusedError,
  on,
  startEventReceiver,
  type KafkaRecord,
} from '../../src/inbox';
import { WaitingAlarm } from '../../src/outbox/alarm';
import { defineEvent, KafkaMessageSender, Outbox, OutboxSender, uuid } from '../../src/outbox';
import { BROKERS, catalog, DATABASE, inTenant, orderMoved, sealed, TOPIC, viewed, type TestDatabase } from '../outbox/setup';
import { createInboxDatabase, effect, letTimePass, nowhere, receiverOn, record } from './setup';

const nothing = (): void => undefined;
async function until(what: () => Promise<boolean>, ms = 20_000): Promise<void> {
  const end = Date.now() + ms;
  while (!(await what())) {
    if (Date.now() > end) throw new Error('it did not happen in time');
    await sleep(100);
  }
}

describe.skipIf(!DATABASE)('the receiving side of the event block on Postgres', () => {
  let database: TestDatabase;
  let logged: string[];
  const logger = { error: (line: string) => void logged.push(line) };
  beforeEach(async () => {
    logged = [];
    database = await createInboxDatabase();
  });
  afterEach(async () => {
    await database.drop();
  });
  const rows = async (text: string): Promise<Record<string, unknown>[]> => (await database.owner.query(text)).rows;
  const steps = async (order: string): Promise<unknown[]> =>
    (await database.owner.query('SELECT step FROM svc.effects WHERE order_id = $1 ORDER BY place', [order])).rows.map(
      (row) => row.step,
    );

  test('an event has its effect once, as its tenant, however often it comes', async () => {
    const receiver = receiverOn(database);
    const message = record();
    await receiver.take([message, message]);
    await receiver.take([message, { ...message, offset: '999999' }]);
    await receiver.workAll();
    await receiver.take([message]);
    await receiver.workAll();
    expect(await rows('SELECT order_id, tenant FROM svc.effects')).toEqual([
      { order_id: Buffer.from(message.key!).toString(), tenant: message.headers.tenant_id },
    ]);
    expect(await rows('SELECT tenant_id, consumer, event_id FROM svc.processed_events')).toEqual([
      { tenant_id: message.headers.tenant_id, consumer: 'svc.orders', event_id: message.headers.event_id },
    ]);
    expect(await rows('SELECT 1 FROM svc.event_inbox')).toEqual([]);
  });

  test('another receiver of the same service gets the event too', async () => {
    const message = record();
    for (const consumer of ['svc.orders', 'svc.other']) {
      const receiver = receiverOn(database, { consumer });
      await receiver.take([message]);
      await receiver.workAll();
    }
    expect(await rows('SELECT 1 FROM svc.effects')).toHaveLength(2);
  });

  test('a database that is away, or a mistake in the code, uses up no try and passes nothing over', async () => {
    const order = randomUUID();
    const mistake = on(orderMoved, async () => {
      throw new TypeError('Jane Doe is undefined');
    });
    const waits: number[] = [];
    await receiverOn(database).take([record({ order, step: 1 }), record({ order, step: 2 })]);
    for (const broken of [{ serviceDb: nowhere() }, { handlers: [mistake] }]) {
      const receiver = receiverOn(database, { ...broken, refusals: 1, logger });
      for (let round = 0; round < 4; round += 1) {
        expect(await receiver.workAll()).toBe(0);
        const [row] = await rows(`SELECT extract(epoch FROM scheduled_at - now())::float AS wait, refusals, failure_code
          FROM svc.event_inbox ORDER BY seq LIMIT 1`);
        waits.push(Number(row!.wait));
        expect(row).toMatchObject({ refusals: 0, failure_code: 'serviceDb' in broken ? 'econnrefused' : 'error' });
        await letTimePass(database);
      }
      expect((await receiver.health()).lastGoodRound).toBeNull();
      if ('serviceDb' in broken) expect((await receiver.health(randomUUID())).lastGoodRound).toBeNull();
    }
    expect(waits.every((wait, index) => index === 0 || wait > waits[index - 1]! * 1.3 || wait > 55)).toBe(true);
    expect(Math.max(...waits)).toBeLessThanOrEqual(60);
    expect(await rows('SELECT 1 FROM svc.event_refused')).toEqual([]);
    expect((await receiverOn(database).health()).oldestWaitingSeconds).toBeGreaterThan(0);

    await receiverOn(database).workAll();
    expect(await steps(order)).toEqual([1, 2]);
    expect(logged.join()).not.toContain('Jane');
  });

  test('a message that waits says so: at once, then now and then, without a word of the event', async () => {
    const receiver = receiverOn(database, {
      logger,
      handlers: [
        on(orderMoved, async () => {
          throw new TypeError('Jane Doe is undefined');
        }),
        on(viewed, async () => {
          throw Object.assign(new Error('x'), { name: 'Jane Doe' });
        }),
      ],
    });
    await receiver.take([record()]);
    const [row] = await rows('SELECT seq FROM svc.event_inbox');
    for (let round = 0; round < 8; round += 1) {
      await receiver.workAll();
      await letTimePass(database);
    }
    const first = `[inbox] svc.orders: message ${row!.seq} waits after try 1: curaos.order.moved.v1 (TypeError, error)`;
    expect(logged).toEqual([first]);
    const clock = spyOn(Date, 'now').mockReturnValue(Date.now() + 301_000);
    try {
      await receiver.workAll();
    } finally {
      clock.mockRestore();
    }
    expect(logged[1]).toBe(`${first.replace('try 1', 'try 9')}, 7 more failures like this since the last line`);
    await receiver.take([record({ type: viewed.type })]);
    await receiver.workAll();
    expect(logged[2]).toContain('curaos.order.viewed.v1 (Error, error)');
    expect(logged).toHaveLength(3);
    expect(logged.join()).not.toContain('Jane');
  });

  test('the alarm rings by itself while a message waits too long, holds its key or cannot be seen', async () => {
    const stuck = on(orderMoved, () => new Promise<void>(() => undefined));
    const receiver = receiverOn(database, { logger, handlers: [stuck], intervalMs: 20, alarmEveryMs: 30, alarmAfterSeconds: 100, handlerMs: 1_000 });
    await receiver.take([record()]);
    receiver.start();
    try {
      await sleep(200);
      expect(logged).toEqual([]);
      await database.owner.query("UPDATE svc.event_inbox SET received_at = now() - interval '200 seconds'");
      await until(async () => logged.some((line) => /ALARM, the oldest message waits for 20\d seconds/.test(line)));
      await receiver.take([record({ value: 'no json' })]);
      await until(async () => logged.some((line) => line.includes('ALARM, 1 given up messages hold their key')));
      await database.owner.query('ALTER TABLE svc.event_refused RENAME TO away');
      await until(async () => logged.some((line) => line.includes('ALARM, nobody can see what waits')));
      await database.owner.query('ALTER TABLE svc.away RENAME TO event_refused');
    } finally {
      await receiver.stop();
    }
    const lines = logged.length;
    await sleep(100);
    expect(logged).toHaveLength(lines);
  });

  test('a look that never answers rings and measures nothing, and the next one works again', async () => {
    let reads: ObservableCallback[] = [];
    metrics.setGlobalMeterProvider({
      getMeter: () => ({
        createObservableGauge: () => ({
          addCallback: (read: ObservableCallback) => reads.push(read),
          removeCallback: (read: ObservableCallback) => (reads = reads.filter((each) => each !== read)),
        }),
      }),
    } as never);
    const lines: string[] = [];
    let hangs = false;
    let asked = 0;
    let answer = nothing;
    const fine = { oldestWaitingSeconds: null, holding: 0, lastGoodRound: null };
    const alarm = new WaitingAlarm(
      'x',
      { direction: 'in', name: 'x' },
      () => {
        asked += 1;
        return hangs ? new Promise((resolve) => (answer = () => resolve(fine))) : Promise.resolve(fine);
      },
      { ...logger, error: (line: string) => void lines.push(line) },
      { alarmEveryMs: 10, alarmLookMs: 20 },
    );
    const measured = (): number => {
      let count = 0;
      for (const read of reads) void read({ observe: () => (count += 1) } as never);
      return count;
    };
    try {
      alarm.start();
      await until(async () => measured() === 3);
      expect(lines).toEqual([]);
      hangs = true;
      await until(async () => lines.length > 2);
      const open = asked;
      expect(measured()).toBe(0);
      expect(new Set(lines)).toEqual(new Set(['x: ALARM, nobody can see what waits (LookTimeoutError)']));
      await until(async () => lines.length > 5);
      expect(asked).toBe(open);
      hangs = false;
      answer();
      await until(async () => measured() === 3);
      hangs = true;
      await until(async () => measured() === 0);
      await alarm.stop();
    } finally {
      metrics.disable();
    }
  });

  test('an answer that comes during a later look is not taken for a new one', async () => {
    let read: ObservableCallback | undefined;
    metrics.setGlobalMeterProvider({
      getMeter: () => ({
        createObservableGauge: (name: string) => ({
          addCallback: (each: ObservableCallback) => {
            if (name === 'curaos_event_holding') read = each;
          },
          removeCallback: () => undefined,
        }),
      }),
    } as never);
    const lines: string[] = [];
    const answers: ((holding: number) => void)[] = [];
    const shown = new Set<number>();
    const alarm = new WaitingAlarm(
      'x',
      { direction: 'in', name: 'x' },
      () => new Promise((resolve) => answers.push((holding) => resolve({ oldestWaitingSeconds: null, holding, lastGoodRound: null }))),
      { ...logger, error: (line: string) => void lines.push(line) },
      { alarmEveryMs: 1_000, alarmLookMs: 900 },
    );
    const look = (): void => void read?.({ observe: (value: number) => shown.add(value) } as never);
    try {
      alarm.start();
      await until(async () => lines.length === 1);
      // The second look runs from 1000 to 1900.
      await Bun.sleep(150);
      expect(answers.length).toBe(1);
      answers[0]!(7);
      await until(async () => answers.length === 2);
      look();
      expect(shown).toEqual(new Set());
      answers[1]!(0);
      await until(async () => {
        look();
        return shown.size > 0;
      });
      expect(shown).toEqual(new Set([0]));
      expect(lines.length).toBe(1);
      answers.at(-1)!(0);
    } finally {
      const stopped = alarm.stop();
      for (const answer of answers) answer(0);
      await stopped;
      metrics.disable();
    }
  });

  test('the gauges of both directions follow the table, and say nothing while it cannot be read', async () => {
    const gauges = new Map<string, Set<ObservableCallback>>();
    metrics.setGlobalMeterProvider({
      getMeter: () => ({
        createObservableGauge: (name: string) => {
          const reads = gauges.get(name) ?? new Set();
          gauges.set(name, reads);
          return { addCallback: (read: ObservableCallback) => reads.add(read), removeCallback: (read: ObservableCallback) => reads.delete(read) };
        },
      }),
    } as never);
    const measured = (direction: string): Record<string, number> => {
      const found: Record<string, number> = {};
      for (const [name, reads] of gauges) {
        const observe = (value: number, labels: { direction: string; name: string }) => {
          if (labels.direction === direction) found[`${name.slice('curaos_event_'.length)} ${labels.name}`] = Math.floor(value);
        };
        for (const read of reads) void read({ observe } as never);
      }
      return found;
    };
    try {
      const receiver = receiverOn(database, { logger, intervalMs: 20, alarmEveryMs: 30 });
      const messages = { send: () => Promise.reject(new Error('x')), close: async () => undefined };
      const sender = new OutboxSender(database.open(database.senderUrl).db, 'svc', catalog, messages, { logger, intervalMs: 20, alarmEveryMs: 30 });
      expect(measured('in')).toEqual({});
      receiver.start();
      sender.start();
      await until(async () => (measured('in')['last_good_round_timestamp_seconds svc.orders'] ?? 0) > Date.now() / 1_000 - 60);
      expect(measured('in')).toMatchObject({ 'oldest_waiting_seconds svc.orders': 0, 'holding svc.orders': 0 });
      await until(async () => measured('out')['holding svc'] === 0);
      await receiver.take([record({ value: 'no json' })]);
      await until(async () => measured('in')['holding svc.orders'] === 1);
      await database.owner.query('ALTER TABLE svc.event_refused RENAME TO away');
      await until(async () => Object.keys(measured('in')).length === 0);
      await database.owner.query('ALTER TABLE svc.away RENAME TO event_refused');
      await until(async () => measured('in')['holding svc.orders'] === 1);
      await Promise.all([receiver.stop(), sender.stop()]);
      expect([measured('in'), measured('out')]).toEqual([{}, {}]);
    } finally {
      metrics.disable();
    }
  });

  test('many bad messages do not hold up a good one, and a round with a bad one is no good round', async () => {
    const good = randomUUID();
    const handler = on(orderMoved, async (event, tx) => {
      if (event.value.order_id !== good) throw new TypeError('x');
      await effect('one')(event, tx);
    });
    const receiver = receiverOn(database, { handlers: [handler], logger });
    await receiver.take(Array.from({ length: 300 }, () => record()));
    await receiver.take([record({ order: good })]);
    let rounds = 0;
    for (; (await steps(good)).length === 0; rounds += 1) await receiver.workAll();
    expect(rounds).toBeLessThanOrEqual(4);

    const { lastGoodRound } = await receiver.health();
    await letTimePass(database);
    await receiver.take([record({ order: good, step: 2 })]);
    expect(await receiver.workAll()).toBe(1);
    expect((await receiver.health()).lastGoodRound).toEqual(lastGoodRound);
    expect(await steps(good)).toEqual([1, 2]);
  });

  test('when nothing works, a round ends and leaves the rest for the next one', async () => {
    const receiver = receiverOn(database, { serviceDb: nowhere(), logger });
    await receiver.take(Array.from({ length: 130 }, () => record()));
    expect(await receiver.workAll()).toBe(0);
    expect(await rows('SELECT count(*)::int AS untouched FROM svc.event_inbox WHERE tries = 0')).toEqual([{ untouched: 30 }]);
    expect(logged).toHaveLength(1);
  });

  test('a missing or malformed tenant blocks every clinic, even for non-UTF8 bytes', async () => {
    const receiver = receiverOn(database, { logger });
    await receiver.take([undefined, 'bad', new Uint8Array(36).fill(255)].map(tenant_id =>
      record({ headers: { tenant_id } }),
    ));
    expect((await receiver.health(randomUUID())).oldestWaitingSeconds).not.toBeNull();
    await receiver.workAll();
    expect((await receiver.health(randomUUID())).holding).toBe(3);
    await expect(receiver.health('')).rejects.toThrow('invalid inbox tenant');
  });

  test('a refusal counts; at the limit the message is kept, rings, holds its key and no other', async () => {
    const [order, other] = [randomUUID(), randomUUID()];
    let known = false;
    const handler = on(
      orderMoved,
      async (event, tx) => {
        await effect('one')(event, tx);
        if (event.value.order_id === order && event.value.step === 1 && !known) {
          throw new MessageRefusedError('order_unknown');
        }
      },
      { refuses: ['order_unknown'] },
    );
    const receiver = receiverOn(database, { handlers: [handler], refusals: 3, logger });
    const tenant = randomUUID();
    const unaffected = randomUUID();
    await receiver.take([record({ order, tenant, step: 1 }), record({ order, tenant, step: 2 }), record({ order: other })]);
    expect((await receiver.health(tenant)).oldestWaitingSeconds).not.toBeNull();
    expect((await receiver.health(unaffected)).oldestWaitingSeconds).toBeNull();
    for (let round = 0; round < 5; round += 1) {
      await receiver.workAll();
      await letTimePass(database);
      expect(await rows('SELECT 1 FROM svc.event_refused')).toHaveLength(round < 2 ? 0 : 1);
    }
    expect([await steps(order), await steps(other)]).toEqual([[], [1]]);
    const [kept] = await rows('SELECT id, failure_code, holds FROM svc.event_refused');
    expect(kept).toMatchObject({ failure_code: 'order_unknown', holds: true });
    expect(logged).toEqual([expect.stringContaining(String(kept!.id))]);
    expect(await receiver.health()).toMatchObject({ holding: 1, setAside: 0 });

    expect(await receiver.health(tenant.toUpperCase())).toMatchObject({ holding: 1 });
    expect(await receiver.health(unaffected)).toMatchObject({ holding: 0, oldestWaitingSeconds: null });
    known = true;
    await expect(receiver.retry(String(kept!.id), 'no name!')).rejects.toThrow('say who');
    expect(await receiver.retry(String(kept!.id), 'ops@curaos')).toBe(true);
    expect(await receiver.retry(String(kept!.id), 'ops@curaos')).toBe(false);
    await receiver.workAll();
    expect(await steps(order)).toEqual([1, 2]);
    expect(await receiver.health()).toMatchObject({ holding: 0, oldestWaitingSeconds: null });
    expect(await rows('SELECT decision, decided_by FROM svc.event_refused')).toEqual([
      { decision: 'retry', decided_by: 'ops@curaos' },
    ]);
  });

  test('a person can let the messages behind go on, and the given up one stays kept', async () => {
    const order = randomUUID();
    const receiver = receiverOn(database, { logger });
    const bad = record({ order, step: 1, fields: { state: 'Jane Doe' } });
    await receiver.take([bad, record({ order, step: 2 })]);
    await receiver.workAll();
    expect(await steps(order)).toEqual([]);
    const [kept] = await rows('SELECT id, raw FROM svc.event_refused');
    expect(await receiver.letGo(String(kept!.id), 'ops')).toBe(true);
    await receiver.take([bad]);
    await receiver.workAll();
    expect(await steps(order)).toEqual([2]);
    expect(await rows('SELECT raw, decision FROM svc.event_refused')).toEqual([{ raw: kept!.raw, decision: 'let_go' }]);
  });

  test('a kind that may be skipped is set aside, and its key goes on', async () => {
    const order = randomUUID();
    const receiver = receiverOn(database, { logger });
    await receiver.take([
      record({ order, type: viewed.type, step: 1, fields: { more: 'x' } }),
      record({ order, type: viewed.type, step: 2 }),
    ]);
    await receiver.workAll();
    expect(await steps(order)).toEqual([2]);
    expect(await receiver.health()).toMatchObject({ holding: 0, setAside: 1 });
  });

  test('no message can stop the intake, and each bad one is kept under a code that repeats nothing', async () => {
    const id = randomUUID();
    const bad: [string, KafkaRecord][] = [
      ['value_unreadable', record({ value: 'Jane Doe' })],
      ['value_unreadable', record({ value: null })],
      ['value_unreadable', record({ value: new Uint8Array([0xff, 0xfe, 0]) })],
      ['value_wrong', record({ value: '[]' })],
      ['value_wrong', record({ fields: { note: 'Jane Doe' } })],
      ['value_wrong', record({ fields: { state: 'Jane\u0000Doe' } })],
      ['key_wrong', record({ key: randomUUID() })],
      ['key_wrong', record({ key: null })],
      ['key_wrong', record({ key: 'Jane Doe\u0000' })],
      ['header_wrong', record({ headers: { event_id: 'Jane Doe' } })],
      ['header_wrong', record({ headers: { tenant_id: undefined } })],
      ['header_wrong', record({ headers: { correlation_id: '' } })],
      ['header_wrong', record({ headers: { occurred_at: 'yesterday' } })],
      ['header_unreadable', record({ headers: { tenant_id: new Uint8Array([0xff]) } })],
      ['type_unknown', record({ type: 'curaos.order.moved.v2' })],
      ['type_unknown', record({ headers: { event_type: undefined } })],
      ['tenant_differs', record({ type: sealed.type, key: id, value: JSON.stringify({ seal_id: id, step: 1 }) })],
    ];
    const receiver = receiverOn(database, { handlers: [on(orderMoved, effect('one')), on(sealed, effect('one'))], logger });
    await receiver.take(bad.map(([, message]) => message));
    await receiver.workAll();
    const kept = await rows('SELECT failure_code, kafka_offset, order_key FROM svc.event_refused ORDER BY seq');
    expect(kept.map((row) => [row.failure_code, row.kafka_offset])).toEqual(
      bad.map(([code, message]) => [code, message.offset]),
    );
    expect(await rows('SELECT 1 FROM svc.effects')).toEqual([]);
    expect(JSON.stringify(kept) + logged.join()).not.toMatch(/Jane|Doe/);
  });

  test('a value that names another tenant than the header is refused', async () => {
    const named = defineEvent('curaos.order.named.v1', { topic: TOPIC, person: false, key: 'order_id' }, { order_id: uuid(), tenant_id: uuid() });
    const receiver = receiverOn(database, { handlers: [on(named, async () => undefined)], logger });
    const order = randomUUID();
    const value = (tenant: string): string => JSON.stringify({ order_id: order, tenant_id: tenant });
    const tenant = randomUUID();
    await receiver.take([
      record({ order, type: named.type, tenant, value: value(tenant) }),
      record({ order, type: named.type, value: value(tenant) }),
    ]);
    await receiver.workAll();
    expect(await rows('SELECT failure_code FROM svc.event_refused')).toEqual([{ failure_code: 'tenant_differs' }]);
    expect(await rows('SELECT 1 FROM svc.processed_events')).toHaveLength(1);
  });

  test('a type on the wrong topic is refused, and one that is ignored passes without a trace', async () => {
    const receiver = receiverOn(database, { ignores: [sealed.type], logger });
    await receiver.take([record({ topic: 'curaos.other.v1' }), record({ type: sealed.type })]);
    await receiver.workAll();
    expect(await rows('SELECT failure_code FROM svc.event_refused')).toEqual([{ failure_code: 'topic_wrong' }]);
    expect(await rows('SELECT 1 FROM svc.event_inbox')).toEqual([]);
  });

  test('a handler that hides an error of the database does not lose its event', async () => {
    let hide = true;
    const handler = on(orderMoved, async (event, tx) => {
      await effect('one')(event, tx);
      if (hide) await Promise.resolve(tx.execute(sql`SELECT 1 / 0`)).catch(() => undefined);
    });
    const receiver = receiverOn(database, { handlers: [handler] });
    const order = randomUUID();
    await receiver.take([record({ order })]);
    expect(await receiver.workAll()).toBe(0);
    hide = false;
    await letTimePass(database);
    await receiver.workAll();
    expect(await steps(order)).toEqual([1]);
  });

  test('a timeout before entering the handler does not advance any clinic clock', async () => {
    const serviceDb = { execute: nothing, transaction: () => new Promise<never>(() => {}) };
    const receiver = receiverOn(database, { serviceDb, handlerMs: 100, logger });
    await receiver.take([record()]);
    expect(await receiver.workAll()).toBe(0);
    expect((await receiver.health(randomUUID())).lastGoodRound).toBeNull();
    expect(await rows('SELECT failure_code FROM svc.event_inbox')).toEqual([{ failure_code: 'too_slow' }]);
  });

  test('a cancelled statement inside the handler counts only for an idle clinic', async () => {
    const tenant = randomUUID();
    const blocked = on(orderMoved, async (_event, tx) => {
      await tx.execute(sql`SELECT set_config('statement_timeout', '50ms', true)`);
      await tx.execute(sql`SELECT pg_sleep(1)`);
    });
    const receiver = receiverOn(database, { handlers: [blocked], logger });
    const held = randomUUID();
    await receiver.take([record({ tenant: held, fields: { unexpected: 'field' } }), record({ tenant })]);
    expect(await receiver.workAll()).toBe(1);
    expect(await rows('SELECT failure_code FROM svc.event_inbox')).toEqual([{ failure_code: '57014' }]);
    expect(await receiver.health(held)).toMatchObject({ holding: 1, oldestWaitingSeconds: null, lastGoodRound: null });
    expect((await receiver.health(randomUUID())).lastGoodRound).not.toBeNull();
    expect((await receiver.health(tenant)).lastGoodRound).toBeNull();
    expect((await receiver.health()).lastGoodRound).toBeNull();
  });

  test('a timed out handler keeps its own clinic waiting but shows progress to an empty clinic', async () => {
    const tenant = randomUUID();
    const idle = randomUUID();
    const stuck = on(orderMoved, async () => new Promise<void>(() => {}));
    const receiver = receiverOn(database, { handlers: [stuck], batch: 1, handlerMs: 200, logger });
    await receiver.take(Array.from({ length: 5 }, () => record({ tenant })));
    expect((await receiver.health(idle)).lastGoodRound).toBeNull();
    const work = receiver.workAll();
    try {
      await until(async () => (await rows('SELECT 1 FROM svc.event_inbox WHERE tries > 0')).length > 0, 2000);
      const early = (await receiver.health(idle)).lastGoodRound;
      expect(early).not.toBeNull();
      expect((await receiver.health(tenant)).lastGoodRound).toBeNull();
      expect((await receiver.health()).lastGoodRound).toBeNull();
      expect(await work).toBe(0);
      expect((await receiver.health(idle)).lastGoodRound!.getTime()).toBeGreaterThan(early!.getTime());
      expect((await receiver.health(tenant)).oldestWaitingSeconds).not.toBeNull();
      expect((await receiver.health()).lastGoodRound).toBeNull();
    } finally {
      await work;
    }
  });

  test('a handler that hangs is cut off, and its message works at the next try', async () => {
    let hang = true;
    let wake = nothing;
    let late: Promise<unknown> = Promise.resolve();
    const handler = on(orderMoved, async (event, tx) => {
      await effect('one')(event, tx);
      if (!hang) return;
      await new Promise<void>((resolve) => (wake = resolve));
      late = Promise.resolve(effect('ghost')(event, tx)).then(() => 'written', () => 'refused');
      await late;
    });
    const { db: serviceDb, pool } = database.open(database.serviceUrl);
    const receiver = receiverOn(database, { handlers: [handler], handlerMs: 400, serviceDb });
    const order = randomUUID();
    await receiver.take([record({ order })]);
    expect(await receiver.workAll()).toBe(0);
    expect(await rows('SELECT failure_code, refusals FROM svc.event_inbox')).toEqual([{ failure_code: 'too_slow', refusals: 0 }]);
    hang = false;
    expect(pool.totalCount - pool.idleCount).toBe(0);
    await letTimePass(database);
    await receiver.workAll();
    wake();
    await sleep(50);
    expect(await late).toBe('refused');
    expect(await rows('SELECT step, copy FROM svc.effects')).toEqual([{ step: 1, copy: 'one' }]);
  });

  test('a code nobody declared is not written down', async () => {
    const handler = on(orderMoved, async () => {
      throw new MessageRefusedError('jane_doe');
    });
    const receiver = receiverOn(database, { handlers: [handler], refusals: 1, logger });
    await receiver.take([record()]);
    await receiver.workAll();
    expect(await rows('SELECT failure_code FROM svc.event_refused')).toEqual([{ failure_code: 'code_undeclared' }]);
    expect(logged.join()).not.toContain('jane');
  });

  test('copies, one of them killed at work, keep the order of each key and do nothing twice', async () => {
    const orders = Array.from({ length: 6 }, () => randomUUID());
    const messages = Array.from({ length: 10 }, (_, step) => orders.map((order) => record({ order, step }))).flat();
    await receiverOn(database).take(messages);
    const copies = ['a', 'b', 'c'].map((name) =>
      Bun.spawn(['bun', `${import.meta.dir}/copy.ts`, database.senderUrl, database.serviceUrl, name], { stdout: 'pipe', stderr: 'inherit' }),
    );
    try {
      let first: unknown;
      await until(async () => (first = (await rows('SELECT copy FROM svc.effects LIMIT 1'))[0]?.copy) !== undefined);
      copies[['a', 'b', 'c'].indexOf(String(first))]!.kill('SIGKILL');
      await until(async () => (await rows('SELECT 1 FROM svc.event_inbox')).length === 0);
    } finally {
      for (const copy of copies) copy.kill('SIGKILL');
      await Promise.all(copies.map((copy) => copy.exited));
    }
    for (const order of orders) expect(await steps(order)).toEqual(Array.from({ length: 10 }, (_, step) => step));
    expect((await rows('SELECT DISTINCT copy FROM svc.effects')).length).toBeGreaterThan(1);
  }, 40_000);

  test('accounts that see too little or too much are refused at the start', async () => {
    const receiver = receiverOn(database);
    await expect(receiver.assertAccounts()).resolves.toBeUndefined();
    const [service, account] = [database.serviceUrl, database.senderUrl].map((url) => new URL(url).username);
    const cases: [string, string, string][] = [
      [`REVOKE DELETE ON svc.event_inbox FROM ${account}`, `GRANT DELETE ON svc.event_inbox TO ${account}`, 'not move'],
      [`DROP POLICY receiver ON svc.event_inbox`, `CREATE POLICY receiver ON svc.event_inbox TO ${account} USING (true) WITH CHECK (true)`, 'not see'],
      [`GRANT INSERT ON svc.processed_events TO ${account}`, `REVOKE INSERT ON svc.processed_events FROM ${account}`, 'only the service'],
      [`GRANT SELECT ON svc.event_refused TO ${service}`, `REVOKE SELECT ON svc.event_refused FROM ${service}`, 'all tenants'],
      [`REVOKE INSERT ON svc.processed_events FROM ${service}`, `GRANT INSERT ON svc.processed_events TO ${service}`, 'not note'],
      [`ALTER ROLE ${account} BYPASSRLS`, `ALTER ROLE ${account} NOBYPASSRLS`, 'row rules'],
      [`ALTER ROLE ${service} BYPASSRLS`, `ALTER ROLE ${service} NOBYPASSRLS`, 'row rules'],
    ];
    for (const [change, back, message] of cases) {
      await database.owner.query(change);
      await expect(receiver.assertAccounts()).rejects.toThrow(message);
      await database.owner.query(back);
    }
    await expect(receiver.assertAccounts()).resolves.toBeUndefined();
    await expect(
      new EventReceiver({ consumer: 'svc.orders', schema: 'nowhere', receiverDb: database.open(database.senderUrl).db, serviceDb: nowhere(), handlers: [on(orderMoved, async () => undefined)] }).assertAccounts(),
    ).rejects.toThrow('not there');
    expect(() => inboxGrantsSql('svc', 'one', 'one')).toThrow('two accounts');
  });

  test('even with a right too many, the service sees no waiting message and no mark of another tenant', async () => {
    const receiver = receiverOn(database);
    await receiver.take([record()]);
    await receiver.workAll();
    await receiver.take([record()]);
    const service = new URL(database.serviceUrl).username;
    await database.owner.query(`GRANT SELECT ON ALL TABLES IN SCHEMA svc TO ${service}`);
    const { db, pool } = database.open(database.serviceUrl);
    expect((await pool.query('SELECT 1 FROM svc.event_inbox')).rows).toEqual([]);
    await inTenant(db, randomUUID(), async (tx) => {
      const seen = (await tx.execute(sql`SELECT 1 FROM svc.processed_events`)) as { rows: unknown[] };
      expect(seen.rows).toEqual([]);
    });
  });

  test('a receiver says at once what is wrong with it', async () => {
    const handlers = [on(orderMoved, async () => undefined)];
    const make = (change: object) => () => receiverOn(database, { handlers, ...change });
    expect(make({ consumer: 'Jane Doe' })).toThrow('looks like');
    expect(make({ handlers: [] })).toThrow('needs a handler');
    expect(make({ ignores: [orderMoved.type] })).toThrow('twice');
    expect(() => on(orderMoved, async () => undefined, { refuses: ['Jane Doe'] })).toThrow('order_unknown');
    expect(() => createInboxTablesSql('a"b')).toThrow('schema');
    const start = (env: Record<string, string>) =>
      startEventReceiver({
        env: env as never,
        receiver: { consumer: 'svc.orders', schema: 'svc', serviceDb: nowhere(), handlers, logger },
        connect: () => {
          throw new Error('not needed');
        },
      });
    await expect(start({})).rejects.toThrow('EVENT_RECEIVER_DATABASE_URL');
    await expect(start({ EVENT_RECEIVER_DATABASE_URL: 'x' })).rejects.toThrow('KAFKA_BROKERS');
    await expect(start({ CURAOS_EVENT_RECEIVER: 'maybe' })).rejects.toThrow('on or off');
    expect((await start({ CURAOS_EVENT_RECEIVER: 'off' })).receiver).toBeUndefined();
    expect(logged).toEqual([expect.stringContaining('switched off')]);
  });

  describe.skipIf(!BROKERS)('and Kafka', () => {
    let topic: string;
    let intakes: KafkaIntake[];
    const moved = () => defineEvent(orderMoved.type, { topic, person: false, key: 'order_id' }, orderMoved.fields);
    const admin = new Kafka({ clientId: 'test', brokers: [BROKERS ?? 'none:1'], logLevel: 0 }).admin();
    beforeEach(async () => {
      topic = `curaos.inbox.${randomUUID()}`;
      intakes = [];
      await admin.connect();
      await admin.createTopics({ topics: [{ topic, numPartitions: 3, replicationFactor: 1 }], waitForLeaders: true });
    });
    afterEach(async () => {
      await Promise.all(intakes.map((intake) => intake.stop()));
      await admin.deleteTopics({ topics: [topic] });
      await admin.disconnect();
    });
    const intakeOf = (groupId: string, take: (records: readonly KafkaRecord[]) => Promise<void>, brokers = [BROKERS!]): KafkaIntake => {
      const intake = new KafkaIntake({ settings: { brokers, clientId: 'test' }, groupId, topics: [topic], take, logger, maxWaitMs: 300 });
      intakes.push(intake);
      return intake;
    };
    const send = async (messages: readonly KafkaRecord[]): Promise<void> => {
      const sender = new KafkaMessageSender({ brokers: [BROKERS!], clientId: 'test' });
      for (const each of messages) {
        await sender.send({
          topic,
          key: Buffer.from(each.key!).toString(),
          value: Buffer.from(each.value!).toString(),
          headers: each.headers as Record<string, string>,
        });
      }
      await sender.close();
    };

    test('while the messages cannot be stored, they stay in Kafka, and all of them come later in order', async () => {
      const group = `g-${randomUUID()}`;
      const order = randomUUID();
      const receiver = receiverOn(database, { handlers: [on(moved(), effect('one'))] });
      await send([1, 2, 3].map((step) => record({ order, step })));
      let tries = 0;
      const first = intakeOf(group, async () => {
        tries += 1;
        throw new Error('Jane Doe');
      });
      first.start();
      await until(async () => tries >= 4);
      expect(first.lastAnswer).not.toBeNull();
      await first.stop();
      const committed = await admin.fetchOffsets({ groupId: group, topics: [topic] });
      expect(committed[0]!.partitions.every((each) => each.offset === '-1')).toBe(true);
      expect(logged.join()).not.toContain('Jane');

      const second = intakeOf(group, (records) => receiver.take(records));
      second.start();
      await until(async () => (await receiver.workAll(), (await steps(order)).length === 3));
      await second.stop();
      let again = 0;
      const third = intakeOf(group, async (records) => void (again += records.length));
      third.start();
      await until(async () => third.lastAnswer !== null);
      await send([record({ order, step: 4 })]);
      await until(async () => again > 0);
      expect(again).toBe(1);
      expect(await steps(order)).toEqual([1, 2, 3]);
    }, 60_000);

    test('Kafka that is away stops no start, and it is found when it is back', async () => {
      const intake = intakeOf(`g-${randomUUID()}`, async () => undefined, ['127.0.0.1:1']);
      intake.start();
      await until(async () => logged.some((line) => line.includes('cannot be reached')));
      expect(intake.lastAnswer).toBeNull();
      await intake.stop();
    }, 30_000);

    test('from one service to another: written, sent, received, once', async () => {
      const definition = moved();
      const outbox = new Outbox('svc', { has: () => true, get: () => definition } as never);
      const [tenant, order] = [randomUUID(), randomUUID()];
      await database.as(tenant, async (tx) => {
        for (let step = 1; step <= 5; step += 1) {
          await outbox.on(tx).enqueue(definition, {
            tenantId: tenant,
            value: { order_id: order, state: 'open', step, moved_at: '2026-12-25T10:00:00.000Z' },
            once: [{ field: 'order_id' }, step],
            correlationId: randomUUID(),
            occurredAt: new Date(),
          });
        }
      });
      const kafka = new KafkaMessageSender({ brokers: [BROKERS!], clientId: 'test' });
      const sender = new OutboxSender(database.open(database.senderUrl).db, 'svc', catalog, kafka);
      await sender.sendAll();
      await sender.stop();
      const receiver = receiverOn(database, { handlers: [on(definition, effect('one'))] });
      const intake = intakeOf(`g-${randomUUID()}`, (records) => receiver.take(records));
      receiver.start();
      intake.start();
      await until(async () => (await steps(order)).length === 5);
      await receiver.stop();
      expect(await steps(order)).toEqual([1, 2, 3, 4, 5]);
      expect(await rows('SELECT DISTINCT tenant FROM svc.effects')).toEqual([{ tenant }]);
    }, 60_000);
  });
});
