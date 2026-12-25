import { schemaName } from '../outbox/schema';

const NAME = /^[a-z_][a-z0-9_]*$/;
const BREAK = ';\n--> statement-breakpoint\n';

/**
 * `event_inbox`: what came from Kafka and waits for its turn. `event_refused`: what was given up, kept for a
 * person who decides. Both belong to the account that receives and are closed to the service.
 * `processed_events`: which event had its effect. The service writes it in the transaction of that effect.
 */
export function createInboxTablesSql(schema: string): string {
  const own = `"${schemaName(schema)}"`;
  const message = `
  consumer        text NOT NULL,
  topic           text NOT NULL,
  partition       integer NOT NULL,
  kafka_offset    bigint NOT NULL,
  order_key       text NOT NULL,
  raw             text NOT NULL,
  fingerprint     text NOT NULL,
  received_at     timestamptz NOT NULL DEFAULT now()`;
  return [
    `CREATE TABLE ${own}.event_inbox (
  seq             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,${message},
  tries           integer NOT NULL DEFAULT 0,
  refusals        integer NOT NULL DEFAULT 0,
  failure_code    text,
  scheduled_at    timestamptz NOT NULL DEFAULT now(),
  locked_until    timestamptz,
  claim_id        uuid,
  CONSTRAINT event_inbox_once UNIQUE (consumer, fingerprint)
)`,
    `CREATE INDEX event_inbox_order_idx ON ${own}.event_inbox (consumer, topic, order_key, seq)`,
    `CREATE INDEX event_inbox_turn_idx ON ${own}.event_inbox (consumer, (tries > 0), scheduled_at, seq)`,
    `CREATE TABLE ${own}.event_refused (
  id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  seq             bigint NOT NULL,${message},
  failure_code    text NOT NULL,
  holds           boolean NOT NULL,
  refused_at      timestamptz NOT NULL DEFAULT now(),
  decision        text CHECK (decision IN ('retry', 'let_go')),
  decided_by      text,
  decided_at      timestamptz,
  CONSTRAINT event_refused_decision CHECK ((decision IS NULL) = (decided_by IS NULL) AND (decision IS NULL) = (decided_at IS NULL))
)`,
    `CREATE INDEX event_refused_open_idx ON ${own}.event_refused (consumer, topic, order_key) WHERE decision IS NULL`,
    `CREATE INDEX event_refused_fingerprint_idx ON ${own}.event_refused (consumer, fingerprint)`,
    `CREATE TABLE ${own}.processed_events (
  tenant_id       uuid NOT NULL,
  consumer        text NOT NULL,
  event_id        uuid NOT NULL,
  processed_at    timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, consumer, event_id)
)`,
    ...['event_inbox', 'event_refused', 'processed_events'].flatMap((table) => [
      `ALTER TABLE ${own}.${table} ENABLE ROW LEVEL SECURITY`,
      `ALTER TABLE ${own}.${table} FORCE ROW LEVEL SECURITY`,
    ]),
    `CREATE POLICY tenant_isolation ON ${own}.processed_events
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid)`,
  ]
    .join(BREAK)
    .concat(';\n');
}

/**
 * The rights of the two accounts. The one that receives may be the one that sends (`outboxGrantsSql`).
 * It never has an effect in the service, and the service never sees messages of all tenants.
 */
export function inboxGrantsSql(schema: string, service: string, receiver: string): string {
  const own = `"${schemaName(schema)}"`;
  for (const role of [service, receiver]) {
    if (!NAME.test(role)) throw new Error('invalid name of a database account');
  }
  if (service === receiver) throw new Error('the service and the receiver need two accounts');
  return [
    `REVOKE ALL ON ${own}.event_inbox, ${own}.event_refused, ${own}.processed_events FROM "${service}", "${receiver}"`,
    `GRANT USAGE ON SCHEMA ${own} TO "${service}", "${receiver}"`,
    `GRANT SELECT, INSERT ON ${own}.processed_events TO "${service}"`,
    `GRANT SELECT, INSERT, DELETE, UPDATE (tries, refusals, failure_code, scheduled_at, locked_until, claim_id) ON ${own}.event_inbox TO "${receiver}"`,
    `GRANT SELECT, INSERT, UPDATE (decision, decided_by, decided_at) ON ${own}.event_refused TO "${receiver}"`,
    ...['event_inbox', 'event_refused'].flatMap((table) => [
      `DROP POLICY IF EXISTS receiver ON ${own}.${table}`,
      `CREATE POLICY receiver ON ${own}.${table} TO "${receiver}" USING (true) WITH CHECK (true)`,
    ]),
  ]
    .join(';\n')
    .concat(';\n');
}
