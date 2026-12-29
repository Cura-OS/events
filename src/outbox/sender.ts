import { randomUUID } from 'node:crypto';
import { sql, type SQL } from 'drizzle-orm';
import { type AlarmOptions, WaitingAlarm } from './alarm';
import type { EventCatalog } from './define-event';
import { inTime } from './in-time';
import { failureOf, type MessageSender } from './kafka';
import { rowsOf, type SqlExecutor } from './outbox';
import type { OutboxLogger } from './logger';
import { schemaName, SENDER_COLUMNS } from './schema';

export type { OutboxLogger } from './logger';

export interface OutboxSenderOptions extends AlarmOptions {
  readonly batch?: number;
  readonly leaseMs?: number;
  readonly intervalMs?: number;
  /**
   * Topics whose events go out although the catalog does not know them, exactly as they stand. For a service that
   * has not declared its events yet: name a topic only after somebody has looked at what its events say. An event
   * of any other topic stays, holds nobody up, and the alarm names the topic.
   */
  readonly undeclaredTopics?: readonly string[];
  readonly logger?: OutboxLogger;
}

export interface OutboxHealth {
  /** Null when nothing waits. */
  readonly oldestWaitingSeconds: number | null;
  readonly held: number;
  readonly setAside: number;
  /** Topics of events that stay, because they are neither declared nor named in `undeclaredTopics`. */
  readonly undeclared: readonly string[];
  /** When everything that was due went out. */
  readonly lastGoodRound: Date | null;
}

interface ClaimedRow {
  readonly id: string;
  readonly topic: string;
  readonly message_key: string;
  readonly value: string | null;
  readonly headers: Record<string, string> | string;
  readonly event_kind: string | null;
  readonly retry_count: number;
}

const DEFAULTS = { batch: 100, leaseMs: 60_000, intervalMs: 1_000, undeclaredTopics: [] as readonly string[] };
const MAX_WAIT_MS = 60_000;

const jsonList = (values: readonly string[]): SQL => sql`(${JSON.stringify(values)}::text)::jsonb`;

/** A row that is due. */
const waits = (alias: SQL): SQL => sql`${alias}.status = 'pending' AND NOT ${alias}.held
  AND ${alias}.scheduled_at <= clock_timestamp()
  AND (${alias}.locked_until IS NULL OR ${alias}.locked_until <= clock_timestamp())`;

class EmptyEventError extends Error {
  override readonly name = 'EmptyEventError';
}

/**
 * Sends what waits in the outbox, in order for each key of a topic; Kafka knows no order across topics. Any number of copies may run: a message is claimed
 * for a while, and one whose earlier neighbour waits is not claimed at all. A message is marked as sent only
 * after Kafka has confirmed it; a crash in between sends it twice, with the same `event_id`.
 */
export class OutboxSender {
  private readonly table: SQL;
  private readonly options: Required<Omit<OutboxSenderOptions, 'logger' | keyof AlarmOptions>>;
  private readonly logger: OutboxLogger;
  private readonly alarm: WaitingAlarm;
  private timer: ReturnType<typeof setInterval> | undefined;
  private round: Promise<unknown> | undefined;
  private lastGoodRound: Date | null = null;

  constructor(
    private readonly db: SqlExecutor,
    private readonly schema: string,
    private readonly catalog: EventCatalog,
    private readonly messages: MessageSender,
    options: OutboxSenderOptions = {},
  ) {
    this.table = sql`${sql.identifier(schemaName(schema))}.domain_outbox`;
    this.options = { ...DEFAULTS, ...options };
    this.logger = options.logger ?? console;
    this.alarm = new WaitingAlarm(
      `[outbox] ${schema}`,
      { direction: 'out', name: schema },
      async () => {
        const { held, ...health } = await this.health();
        return { ...health, holding: held };
      },
      this.logger,
      options,
    );
  }

  /**
   * Refuses an account that would not see the waiting events, or that may do more than send. The row rules
   * hide rows without an error, so without this check an empty outbox and a blind sender look the same.
   */
  async assertAccount(): Promise<void> {
    const [account] = rowsOf<{ everything: boolean; rule: boolean; sees: boolean; writes: boolean; sends: boolean; content: boolean }>(
      await this.db.execute(sql`
        SELECT (SELECT rolsuper OR rolbypassrls FROM pg_roles WHERE rolname = current_user) AS everything,
               EXISTS (SELECT 1 FROM pg_policies WHERE schemaname = ${this.schema}
                 AND tablename = 'domain_outbox' AND current_user = ANY (roles)) AS rule,
               has_table_privilege(c.oid, 'SELECT') AS sees,
               has_table_privilege(c.oid, 'INSERT, DELETE, TRUNCATE') AS writes,
               (SELECT bool_and(has_column_privilege(c.oid, name, 'UPDATE'))
                  FROM unnest(${sql.raw(`ARRAY[${SENDER_COLUMNS.map((name) => `'${name}'`).join(', ')}]`)}) AS name) AS sends,
               (SELECT bool_or(has_column_privilege(c.oid, attname, 'UPDATE')) FROM pg_attribute
                  WHERE attrelid = c.oid AND attnum > 0 AND NOT attisdropped
                    AND NOT attname = ANY (${sql.raw(`ARRAY[${SENDER_COLUMNS.map((name) => `'${name}'`).join(', ')}]`)})) AS content
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = ${this.schema} AND c.relname = 'domain_outbox'`),
    );
    const refuse = (why: string): never => {
      throw new Error(`the account that sends events of ${this.schema} is refused: ${why}`);
    };
    if (!account) return refuse('there is no table domain_outbox, or it may not be seen');
    if (account.everything) refuse('it is a superuser or ignores the row rules, and may see only one table');
    if (!account.rule) refuse('no row rule lets it see the events of all tenants, so it would find none');
    if (!account.sees || !account.sends) refuse('it may not read the events or not mark them as sent');
    if (account.writes) refuse('it may add or delete events, and should only send them');
    if (account.content) refuse('it may change what an event says or whose it is, and should only send it');
  }

  start(): void {
    if (this.timer) return;
    this.timer = setInterval(() => {
      if (this.round) return;
      this.round = this.sendAll()
        .catch((error: unknown) => {
          this.logger.error(
            `[outbox] ${this.schema}: a round failed (${error instanceof Error ? error.name : 'unknown'})`,
          );
        })
        .finally(() => {
          this.round = undefined;
        });
    }, this.options.intervalMs);
    this.timer.unref?.();
    this.alarm.start();
  }

  async stop(): Promise<void> {
    clearInterval(this.timer);
    this.timer = undefined;
    await this.round;
    await this.alarm.stop();
    await this.messages.close();
  }

  /**
   * Until nothing is due any more, or until something could not be sent. A batch gets the time for which it is claimed. One
   * that hangs is given up then: its messages are free again, and all others must not wait for it.
   */
  async sendAll(): Promise<number> {
    let sent = 0;
    for (;;) {
      // oxlint-disable-next-line eslint/no-await-in-loop -- the next batch depends on what this one freed
      const round = await inTime(this.sendBatch(), this.options.leaseMs);
      sent += round.sent;
      if (round.claimed === 0) break;
      if (round.sent < round.claimed) return sent;
    }
    // Only now: a round in which something could not go out is no good one.
    this.lastGoodRound = new Date();
    return sent;
  }

  private async sendBatch(): Promise<{ readonly claimed: number; readonly sent: number }> {
    const claimId = randomUUID();
    const rows = rowsOf<ClaimedRow>(await this.db.execute(this.claimSql(claimId)));
    // Each row of a batch has a topic and key of its own, so they may go at the same time.
    const results = await Promise.all(rows.map((row) => this.sendOne(row, claimId)));
    return { claimed: rows.length, sent: results.filter(Boolean).length };
  }

  /** An event somebody has looked at: declared, or its topic is named. */
  private known(alias: SQL): SQL {
    return sql`(coalesce(${jsonList(this.catalog.types())} ? ${alias}.event_kind, false)
      OR ${jsonList(this.options.undeclaredTopics)} ? ${alias}.topic)`;
  }

  /** The first waiting message of each key of a topic. The kinds of event take turns, so a flood of one holds up no other. */
  private claimSql(claimId: string): SQL {
    const { table } = this;
    return sql`
      WITH ready AS (
        SELECT own.id, own.seq, row_number() OVER (PARTITION BY own.event_kind ORDER BY own.seq) AS turn
        FROM ${table} AS own
        WHERE ${waits(sql`own`)} AND ${this.known(sql`own`)} AND NOT EXISTS (
          SELECT 1 FROM ${table} AS earlier
          WHERE earlier.tenant_id = own.tenant_id AND earlier.topic = own.topic AND earlier.message_key = own.message_key
            AND earlier.status = 'pending' AND earlier.seq < own.seq AND ${this.known(sql`earlier`)})
      ), claim AS (
        SELECT chosen.id FROM ${table} AS chosen JOIN ready ON ready.id = chosen.id
        WHERE ${waits(sql`chosen`)}
        ORDER BY ready.turn, ready.seq LIMIT ${this.options.batch}
        FOR UPDATE OF chosen SKIP LOCKED
      )
      UPDATE ${table} AS message
      SET claim_id = ${claimId}::uuid,
          locked_until = clock_timestamp() + ${this.options.leaseMs} * interval '1 millisecond'
      FROM claim WHERE message.id = claim.id
      RETURNING message.id, message.topic, message.message_key, message.headers,
                coalesce(message.value, to_jsonb(message) ->> 'payload') AS value,
                message.event_kind, message.retry_count`;
  }

  private async sendOne(row: ClaimedRow, claimId: string): Promise<boolean> {
    try {
      // Kafka takes an empty message as "forget this key", and it would count as sent.
      if (row.value === null) throw new EmptyEventError();
      await this.messages.send({
        topic: row.topic,
        key: row.message_key,
        value: row.value,
        headers: typeof row.headers === 'string' ? (JSON.parse(row.headers) as Record<string, string>) : row.headers,
      });
    } catch (error) {
      await this.failed(row, claimId, error);
      return false;
    }
    await this.db.execute(sql`
      UPDATE ${this.table}
      SET status = 'published', published_at = clock_timestamp(), locked_until = NULL, claim_id = NULL,
          failure_code = NULL
      WHERE id = ${row.id}::uuid AND claim_id = ${claimId}::uuid`);
    return true;
  }

  private async failed(row: ClaimedRow, claimId: string, error: unknown): Promise<void> {
    const { forGood, code } = error instanceof EmptyEventError ? { forGood: true, code: 'no_value' } : failureOf(error);
    const rule = row.event_kind === null ? undefined : this.catalog.get(row.event_kind)?.whenRefused;
    const skip = forGood && rule !== undefined && rule !== 'hold';
    const hold = forGood && !skip;
    const waitMs = Math.min(1_000 * 2 ** Math.min(row.retry_count, 6), MAX_WAIT_MS);
    await this.db.execute(sql`
      UPDATE ${this.table}
      SET status = ${skip ? 'failed' : 'pending'}, held = ${hold}, failure_code = ${code},
          retry_count = retry_count + 1, locked_until = NULL, claim_id = NULL,
          scheduled_at = clock_timestamp() + ${waitMs} * interval '1 millisecond'
      WHERE id = ${row.id}::uuid AND claim_id = ${claimId}::uuid`);
    if (forGood) {
      this.logger.error(
        `[outbox] ${row.topic} event ${row.id} is refused for good (${code}) and ${hold ? 'holds its key' : 'is set aside'}`,
      );
    }
  }

  /** Lets a held or set aside event go out again, with the same number, before what waits behind it. */
  async resend(eventId: string, by: string): Promise<boolean> {
    if (!/^[A-Za-z0-9][A-Za-z0-9._@-]{1,63}$/.test(by)) throw new Error('say who sends the event again');
    const rows = rowsOf(
      await this.db.execute(sql`
        UPDATE ${this.table}
        SET status = 'pending', held = false, scheduled_at = clock_timestamp(), resent_by = ${by},
            resent_at = clock_timestamp()
        WHERE id = ${eventId}::uuid AND (held OR status = 'failed') RETURNING id`),
    );
    return rows.length === 1;
  }

  async health(): Promise<OutboxHealth> {
    const [row] = rowsOf<{
      oldest: string | number | null;
      held: string | number;
      aside: string | number;
      undeclared: readonly string[] | string | null;
    }>(
      await this.db.execute(sql`
        SELECT extract(epoch FROM clock_timestamp() - min(created_at) FILTER (WHERE status = 'pending' AND known)) AS oldest,
               count(*) FILTER (WHERE held) AS held, count(*) FILTER (WHERE status = 'failed') AS aside,
               jsonb_agg(DISTINCT topic) FILTER (WHERE status = 'pending' AND NOT known) AS undeclared
        FROM (SELECT status, held, created_at, topic, ${this.known(sql`waiting`)} AS known
              FROM ${this.table} AS waiting WHERE status <> 'published') AS rows`),
    );
    return {
      oldestWaitingSeconds: row?.oldest == null ? null : Number(row.oldest),
      held: Number(row?.held ?? 0),
      setAside: Number(row?.aside ?? 0),
      undeclared: typeof row?.undeclared === 'string' ? (JSON.parse(row.undeclared) as string[]) : (row?.undeclared ?? []),
      lastGoodRound: this.lastGoodRound,
    };
  }
}
