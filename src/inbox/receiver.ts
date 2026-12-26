import { randomUUID } from 'node:crypto';
import { sql, type SQL } from 'drizzle-orm';
import { type AlarmOptions, errorName, WaitingAlarm } from '../outbox/alarm';
import { UUID } from '../outbox/fields';
import { inTime, TooSlowError } from '../outbox/in-time';
import type { EventDefinition } from '../outbox/define-event';
import { rowsOf, type SqlExecutor } from '../outbox/outbox';
import { schemaName } from '../outbox/schema';
import type { OutboxLogger } from '../outbox/sender';
import { read, store, type KafkaRecord, type ReceivedEvent } from './message';

/**
 * Says: this message is bad, and it will not get better by waiting. Only this uses up a try. Everything else
 * that goes wrong, a database that is away or a mistake in the code, lets the message wait.
 */
export class MessageRefusedError extends Error {
  constructor(readonly code: string) {
    super('the message is refused');
    this.name = 'MessageRefusedError';
  }
}

export interface EventHandler {
  readonly definition: EventDefinition;
  /** The codes `handle` may refuse with. No other word is written down. */
  readonly refuses: readonly string[];
  readonly handle: (event: ReceivedEvent, tx: SqlExecutor) => Promise<void>;
}

/** The effect belongs in `tx`. It is there exactly when the event counts as done, however often it comes. */
export function on(
  definition: EventDefinition,
  handle: EventHandler['handle'],
  options: { readonly refuses?: readonly string[] } = {},
): EventHandler {
  const refuses = options.refuses ?? [];
  if (refuses.some((code) => !/^[a-z][a-z0-9_]{2,63}$/.test(code))) {
    throw new Error(`event ${definition.type}: a code of refusal looks like order_unknown`);
  }
  return { definition, handle, refuses };
}

export interface EventReceiverOptions extends AlarmOptions {
  /** The name of this receiver. It stays the same for ever: with a new one, every event has its effect again. */
  readonly consumer: string;
  readonly schema: string;
  /** The account that receives: sees the waiting messages of all tenants, and nothing of the service. */
  readonly receiverDb: SqlExecutor;
  /** The account of the service. Its pool needs a listener for `error` on each connection. */
  readonly serviceDb: SqlExecutor;
  readonly handlers: readonly EventHandler[];
  /** Types on the same topics that this service does not want. Any other type holds its key and rings. */
  readonly ignores?: readonly string[];
  /** How often a message may be refused by its handler before it is given up. */
  readonly refusals?: number;
  readonly batch?: number;
  /** A handler that takes longer is cut off, and its message waits. */
  readonly handlerMs?: number;
  readonly intervalMs?: number;
  readonly logger?: OutboxLogger;
}

export interface InboxHealth {
  /** Null when nothing waits. */
  readonly oldestWaitingSeconds: number | null;
  /** Given up and not decided yet: these hold their key. */
  readonly holding: number;
  /** Given up and not decided yet, their key goes on. */
  readonly setAside: number;
  /** Last clean round, or the last worker progress for a clinic with no pending or held work. */
  readonly lastGoodRound: Date | null;
}

interface ClaimedRow {
  readonly seq: string | number;
  readonly topic: string;
  readonly raw: string;
  readonly tries: number;
  readonly refusals: number;
}

const FIRST_WAIT_MS = 1_000;
const MAX_WAIT_MS = 60_000;
const INSERT_ROWS = 100;
/** So many batches in a row without one good message look like an outage: the next round tries again. */
const BAD_BATCHES = 10;
const SAY_AGAIN_MS = 300_000;
const CONSUMER = /^[a-z][a-z0-9.-]{2,99}$/;
const PERSON = /^[A-Za-z0-9][A-Za-z0-9._@-]{1,63}$/;

export class EventReceiver {
  readonly topics: readonly string[];
  readonly consumer: string;
  private readonly inbox: SQL;
  private readonly refused: SQL;
  private readonly processed: SQL;
  private readonly handlers: ReadonlyMap<string, EventHandler>;
  private readonly ignores: ReadonlySet<string>;
  private readonly logger: OutboxLogger;
  private readonly limits: { refusals: number; batch: number; handlerMs: number; intervalMs: number };
  private timer: ReturnType<typeof setInterval> | undefined;
  private round: Promise<unknown> | undefined;
  private lastGoodRound: Date | null = null;
  private lastProgress: Date | null = null;
  private readonly alarm: WaitingAlarm;
  /** By type and error, when it was last said and how often it happened since. */
  private readonly said = new Map<string, { at: number; since: number }>();

  constructor(private readonly options: EventReceiverOptions) {
    const { consumer, schema, handlers, ignores = [] } = options;
    if (!CONSUMER.test(consumer)) throw new Error('the name of a receiver looks like workflow-core.orders');
    if (handlers.length === 0) throw new Error('a receiver needs a handler');
    const types = [...handlers.map(({ definition }) => definition.type), ...ignores];
    if (new Set(types).size !== types.length) throw new Error('an event type is handled or ignored twice');
    const own = sql.identifier(schemaName(schema));
    this.inbox = sql`${own}.event_inbox`;
    this.refused = sql`${own}.event_refused`;
    this.processed = sql`${own}.processed_events`;
    this.consumer = consumer;
    this.handlers = new Map(handlers.map((handler) => [handler.definition.type, handler]));
    this.ignores = new Set(ignores);
    this.topics = [...new Set(handlers.map(({ definition }) => definition.topic))];
    this.logger = options.logger ?? console;
    this.alarm = new WaitingAlarm(`[inbox] ${consumer}`, { direction: 'in', name: consumer }, () => this.health(), this.logger, options);
    this.limits = {
      refusals: options.refusals ?? 5,
      batch: options.batch ?? 10,
      handlerMs: options.handlerMs ?? 30_000,
      intervalMs: options.intervalMs ?? 1_000,
    };
  }

  /** Refuses accounts that would see too little, which looks like no work, or too much. */
  async assertAccounts(): Promise<void> {
    const refuse = (why: string): never => {
      throw new Error(`the receiver ${this.consumer} is refused: ${why}`);
    };
    const { schema } = this.options;
    const right = (table: string, rights: string): SQL =>
      sql`has_table_privilege(to_regclass(${`"${schema}".${table}`}), ${rights})`;
    const everything = sql`(SELECT rolsuper OR rolbypassrls FROM pg_roles WHERE rolname = current_user)`;
    const [receiver] = rowsOf<Record<'everything' | 'rules' | 'works' | 'effects', boolean | null>>(
      await this.options.receiverDb.execute(sql`
        SELECT ${everything} AS everything,
               (SELECT count(*) = 2 FROM pg_policies WHERE schemaname = ${schema} AND policyname = 'receiver'
                  AND tablename IN ('event_inbox', 'event_refused') AND current_user = ANY (roles)) AS rules,
               ${right('event_inbox', 'SELECT')} AND ${right('event_inbox', 'INSERT')}
                 AND ${right('event_inbox', 'DELETE')} AND ${right('event_refused', 'SELECT')}
                 AND ${right('event_refused', 'INSERT')} AS works,
               ${right('processed_events', 'INSERT, UPDATE, DELETE')} AS effects`),
    );
    if (receiver?.works == null) return refuse('its tables are not there');
    if (receiver.everything) refuse('its account is a superuser or ignores the row rules');
    if (!receiver.rules || !receiver.works) refuse('its account may not see or not move the waiting messages');
    if (receiver.effects) refuse('its account may say that an event had its effect, only the service may');
    const [service] = rowsOf<Record<'everything' | 'sees' | 'works', boolean>>(
      await this.options.serviceDb.execute(sql`
        SELECT ${everything} AS everything,
               ${right('event_inbox', 'SELECT, INSERT, UPDATE, DELETE')}
                 OR ${right('event_refused', 'SELECT, INSERT, UPDATE, DELETE')} AS sees,
               ${right('processed_events', 'SELECT')} AND ${right('processed_events', 'INSERT')} AS works`),
    );
    if (!service || service.everything) return refuse('the account of the service ignores the row rules');
    if (service.sees) refuse('the account of the service may see or change the messages of all tenants');
    if (!service.works) refuse('the account of the service may not note that an event had its effect');
  }

  /** Puts messages into the table, in their order. Kafka may forget them only after this. */
  async take(records: readonly KafkaRecord[]): Promise<void> {
    for (let from = 0; from < records.length; from += INSERT_ROWS) {
      const rows = JSON.stringify(records.slice(from, from + INSERT_ROWS).map(store));
      // oxlint-disable-next-line eslint/no-await-in-loop -- their order is the order of the work
      await this.options.receiverDb.execute(sql`
        INSERT INTO ${this.inbox} (consumer, topic, partition, kafka_offset, order_key, raw, fingerprint)
        SELECT ${this.consumer}, entry ->> 'topic', (entry ->> 'partition')::integer, (entry ->> 'offset')::bigint,
               entry ->> 'orderKey', entry ->> 'raw', entry ->> 'fingerprint'
        FROM jsonb_array_elements(${rows}::jsonb) WITH ORDINALITY AS item (entry, place)
        WHERE NOT EXISTS (
          SELECT 1 FROM ${this.refused} AS known
          WHERE known.consumer = ${this.consumer} AND known.fingerprint = entry ->> 'fingerprint')
        ORDER BY place
        ON CONFLICT ON CONSTRAINT event_inbox_once DO NOTHING`);
    }
  }

  start(): void {
    if (this.timer) return;
    this.timer = setInterval(() => {
      if (this.round) return;
      this.round = this.workAll()
        .catch((error: unknown) => {
          this.logger.error(`[inbox] ${this.consumer}: a round failed (${codeOf(error)})`);
        })
        .finally(() => {
          this.round = undefined;
        });
    }, this.limits.intervalMs);
    this.timer.unref?.();
    this.alarm.start();
  }

  async stop(): Promise<void> {
    clearInterval(this.timer);
    this.timer = undefined;
    await this.round;
    await this.alarm.stop();
  }

  /** Until nothing is due any more, or until nothing works any more. A few bad messages stop no other. */
  async workAll(): Promise<number> {
    let done = 0;
    let bad = 0;
    let badBatches = 0;
    for (;;) {
      const claimId = randomUUID();
      // oxlint-disable-next-line eslint/no-await-in-loop -- the next batch depends on what this one freed
      const rows = rowsOf<ClaimedRow>(await this.options.receiverDb.execute(this.claimSql(claimId)));
      if (rows.length === 0) break;
      // Each row of a batch has a key of its own, so they may go at the same time.
      // oxlint-disable-next-line eslint/no-await-in-loop -- as above
      const results = await Promise.allSettled(rows.map((row) => this.workOne(row, claimId)));
      const broken = results.find((result) => result.status === 'rejected');
      if (broken) throw broken.reason;
      const good = results.filter((result) => result.status === 'fulfilled' && result.value).length;
      done += good;
      bad += rows.length - good;
      badBatches = good === 0 ? badBatches + 1 : 0;
      if (badBatches === BAD_BATCHES) return done;
    }
    if (bad === 0) {
      this.lastGoodRound = new Date();
      this.lastProgress = this.lastGoodRound;
    }
    return done;
  }

  /**
   * The first waiting message of each key, unless a given up one holds the key. Those that never failed go
   * first, so that many bad ones cannot hold up a good one.
   */
  private claimSql(claimId: string): SQL {
    const free = (alias: SQL): SQL => sql`${alias}.consumer = ${this.consumer}
      AND ${alias}.scheduled_at <= clock_timestamp()
      AND (${alias}.locked_until IS NULL OR ${alias}.locked_until <= clock_timestamp())`;
    return sql`
      WITH claim AS (
        SELECT own.seq FROM ${this.inbox} AS own
        WHERE ${free(sql`own`)}
          AND NOT EXISTS (
            SELECT 1 FROM ${this.inbox} AS earlier
            WHERE earlier.consumer = own.consumer AND earlier.topic = own.topic
              AND earlier.order_key = own.order_key AND earlier.seq < own.seq)
          AND NOT EXISTS (
            SELECT 1 FROM ${this.refused} AS holder
            WHERE holder.consumer = own.consumer AND holder.topic = own.topic
              AND holder.order_key = own.order_key AND holder.holds AND holder.decision IS NULL)
        ORDER BY (own.tries > 0), own.scheduled_at, own.seq LIMIT ${this.limits.batch}
        FOR UPDATE OF own SKIP LOCKED
      )
      UPDATE ${this.inbox} AS message
      SET claim_id = ${claimId}::uuid,
          locked_until = clock_timestamp() + ${this.limits.handlerMs * 2} * interval '1 millisecond'
      FROM claim WHERE message.seq = claim.seq
      RETURNING message.seq, message.topic, message.raw, message.tries, message.refusals`;
  }

  private async workOne(row: ClaimedRow, claimId: string): Promise<boolean> {
    const reading = read(row.topic, row.raw, (type) => this.handlers.get(type)?.definition);
    if ('refused' in reading) {
      if (reading.refused === 'type_unknown' && this.ignores.has(typeIn(row.raw))) {
        await this.finish(row, claimId);
        return true;
      }
      await this.giveUp(row, claimId, reading.refused, reading.definition);
      return true;
    }
    const handler = this.handlers.get(reading.event.type)!;
    let entered = false;
    try {
      await this.effect(handler, reading.event, () => { entered = true; });
    } catch (error) {
      if (!(error instanceof MessageRefusedError)) {
        this.sayThatItWaits(row, reading.event.type, error);
        const code = codeOf(error);
        await this.wait(row, claimId, code, 0);
        // PostgreSQL's statement timeout (57014) can beat the handler timer.
        // A connection timeout before the handler ran proves nothing about the service.
        if (entered && (error instanceof TooSlowError || code === '57014')) this.lastProgress = new Date();
        return false;
      }
      const code = handler.refuses.includes(error.code) ? error.code : 'code_undeclared';
      if (row.refusals + 1 >= this.limits.refusals) {
        await this.giveUp(row, claimId, code, handler.definition);
        return true;
      }
      await this.wait(row, claimId, code, 1);
      return false;
    }
    await this.finish(row, claimId);
    this.lastProgress = new Date();
    return true;
  }

  /** At the first failure and then now and then, so that an outage does not fill the log. */
  private sayThatItWaits(row: ClaimedRow, type: string, error: unknown): void {
    const what = `${type} (${errorName(error)}, ${codeOf(error)})`;
    const last = this.said.get(what);
    if (last && Date.now() - last.at < SAY_AGAIN_MS) {
      last.since += 1;
      return;
    }
    this.said.set(what, { at: Date.now(), since: 0 });
    this.logger.error(
      `[inbox] ${this.consumer}: message ${row.seq} waits after try ${row.tries + 1}: ${what}${last ? `, ${last.since} more failures like this since the last line` : ''}`,
    );
  }

  /** The effect and the note of it, in one transaction of the service, as the tenant of the event. */
  private async effect(handler: EventHandler, event: ReceivedEvent, entered: () => void): Promise<void> {
    const { serviceDb } = this.options;
    if (!serviceDb.transaction) throw new Error('a receiver needs a database that can open a transaction');
    const { handlerMs } = this.limits;
    let tooSlow: TooSlowError | undefined;
    const work = serviceDb.transaction(async (tx) => {
      // The database ends what was left alone, so it cannot block the next try.
      await tx.execute(sql`SELECT set_config('app.tenant_id', ${event.tenantId}, true),
        set_config('idle_in_transaction_session_timeout', ${`${handlerMs * 2}ms`}, true),
        set_config('statement_timeout', ${`${handlerMs}ms`}, true)`);
      const noted = rowsOf(
        await tx.execute(sql`
          INSERT INTO ${this.processed} (tenant_id, consumer, event_id)
          VALUES (${event.tenantId}::uuid, ${this.consumer}, ${event.eventId}::uuid)
          ON CONFLICT DO NOTHING RETURNING event_id`),
      );
      if (noted.length === 0) return;
      try {
        entered();
        await inTime(handler.handle(event, tx), handlerMs);
      } catch (error) {
        if (error instanceof TooSlowError) {
          tooSlow = error;
          // The handler still runs and holds `tx`. Its connection ends here, so it goes to nobody else.
          await Promise.resolve(tx.execute(sql`SELECT pg_terminate_backend(pg_backend_pid())`)).catch(() => undefined);
        }
        throw error;
      }
      // A handler may have caught an error of the database. Then a commit would quietly undo everything.
      await tx.execute(sql`SELECT 1`);
    });
    // For a database that answers nothing at all.
    await inTime(work, handlerMs * 1.5).catch((error: unknown) => {
      // The rollback on the ended connection fails too, and would cover the reason.
      throw tooSlow ?? error;
    });
  }

  private async finish(row: ClaimedRow, claimId: string): Promise<void> {
    await this.options.receiverDb.execute(
      sql`DELETE FROM ${this.inbox} WHERE seq = ${row.seq} AND claim_id = ${claimId}::uuid`,
    );
  }

  private async wait(row: ClaimedRow, claimId: string, code: string, refusals: 0 | 1): Promise<void> {
    const waitMs = Math.min(FIRST_WAIT_MS * 2 ** Math.min(row.tries, 6), MAX_WAIT_MS);
    await this.options.receiverDb.execute(sql`
      UPDATE ${this.inbox}
      SET tries = tries + 1, refusals = refusals + ${refusals}, failure_code = ${code}, locked_until = NULL,
          claim_id = NULL, scheduled_at = clock_timestamp() + ${waitMs} * interval '1 millisecond'
      WHERE seq = ${row.seq} AND claim_id = ${claimId}::uuid`);
  }

  private async giveUp(
    row: ClaimedRow,
    claimId: string,
    code: string,
    definition: EventDefinition | undefined,
  ): Promise<void> {
    const holds = definition === undefined || definition.whenRefused === 'hold';
    const [kept] = rowsOf<{ id: string }>(
      await this.options.receiverDb.execute(sql`
        WITH given_up AS (
          DELETE FROM ${this.inbox} WHERE seq = ${row.seq} AND claim_id = ${claimId}::uuid RETURNING *
        )
        INSERT INTO ${this.refused} (seq, consumer, topic, partition, kafka_offset, order_key, raw, fingerprint,
                                     received_at, failure_code, holds)
        SELECT seq, consumer, topic, partition, kafka_offset, order_key, raw, fingerprint, received_at,
               ${code}, ${holds} FROM given_up
        RETURNING id`),
    );
    if (kept) {
      this.logger.error(
        `[inbox] ${this.consumer}: message ${kept.id} on ${row.topic} is given up (${code}) and ${holds ? 'holds its key' : 'is set aside'}`,
      );
    }
  }

  /** Lets a given up message try again, for example after a repair, before what waits behind it. */
  async retry(id: string, by: string): Promise<boolean> {
    return this.decide(id, by, 'retry');
  }

  /** Lets the messages behind a given up one go on without it. It stays in the table. */
  async letGo(id: string, by: string): Promise<boolean> {
    return this.decide(id, by, 'let_go');
  }

  private async decide(id: string, by: string, decision: 'retry' | 'let_go'): Promise<boolean> {
    if (!PERSON.test(by)) throw new Error('say who decides about the message');
    const rows = rowsOf(
      await this.options.receiverDb.execute(sql`
        WITH decided AS (
          UPDATE ${this.refused}
          SET decision = ${decision}, decided_by = ${by}, decided_at = clock_timestamp()
          WHERE id = ${id}::uuid AND consumer = ${this.consumer} AND decision IS NULL RETURNING *
        ), again AS (
          INSERT INTO ${this.inbox} (seq, consumer, topic, partition, kafka_offset, order_key, raw, fingerprint, received_at)
          OVERRIDING SYSTEM VALUE
          SELECT seq, consumer, topic, partition, kafka_offset, order_key, raw, fingerprint, received_at
          FROM decided WHERE decision = 'retry'
        )
        SELECT id FROM decided`),
    );
    return rows.length === 1;
  }

  /** Unattributable records count everywhere. Only a proven empty clinic can use progress during a round. */
  async health(tenantId?: string): Promise<InboxHealth> {
    const tenant = tenantId?.toLowerCase();
    if (tenant !== undefined && !UUID.test(tenant)) throw new Error('invalid inbox tenant');
    // store() keeps arbitrary bytes as base64. A UUID is exactly 36 bytes. Escape binary data
    // instead of decoding as UTF-8 so even a malformed header can be counted safely.
    const scope = tenant === undefined ? sql`` : sql`
      AND coalesce(CASE WHEN raw::jsonb #>> '{headers,tenant_id}' ~ '^[A-Za-z0-9+/]{48}$'
        THEN substring(encode(decode(raw::jsonb #>> '{headers,tenant_id}', 'base64'), 'escape')
                       FROM ${UUID.source}) END, ${tenant}) = ${tenant}`;
    const [row] = rowsOf<{ oldest: string | number | null; holding: string | number; aside: string | number }>(
      await this.options.receiverDb.execute(sql`
        SELECT (SELECT extract(epoch FROM clock_timestamp() - min(received_at)) FROM ${this.inbox}
                 WHERE consumer = ${this.consumer} ${scope}) AS oldest,
               count(*) FILTER (WHERE holds) AS holding, count(*) FILTER (WHERE NOT holds) AS aside
        FROM ${this.refused} WHERE consumer = ${this.consumer} AND decision IS NULL ${scope}`),
    );
    return {
      oldestWaitingSeconds: row?.oldest == null ? null : Number(row.oldest),
      holding: Number(row?.holding ?? 0),
      setAside: Number(row?.aside ?? 0),
      lastGoodRound: tenant !== undefined && row?.oldest === null && Number(row.holding) === 0
        ? this.lastProgress : this.lastGoodRound,
    };
  }
}

function typeIn(raw: string): string {
  const { headers } = JSON.parse(raw) as { headers: Record<string, string> };
  return Buffer.from(headers.event_type ?? '', 'base64').toString('utf8');
}

/** A code only. The text of an error can repeat what stands in the event. */
export function codeOf(error: unknown): string {
  if (error instanceof TooSlowError) return 'too_slow';
  for (let cause = error, depth = 0; cause && depth < 5; depth += 1) {
    const { code, cause: next } = cause as { code?: unknown; cause?: unknown };
    if (typeof code === 'string' && /^(?:[0-9A-Z]{5}|E[A-Z]{3,20})$/.test(code)) return code.toLowerCase();
    cause = next;
  }
  return 'error';
}
