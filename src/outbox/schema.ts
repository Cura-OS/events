const SCHEMA = /^[a-z_][a-z0-9_]*$/;

export function schemaName(name: string): string {
  if (!SCHEMA.test(name)) throw new Error('invalid database schema of the outbox');
  return name;
}

const NEW_COLUMNS = `
  value           text,
  content_hash    text,
  event_kind      text,
  failure_code    text,
  held            boolean NOT NULL DEFAULT false,
  resent_by       text,
  resent_at       timestamptz`;

/** The table as a service without one gets it. Statements are separated the way drizzle does it. */
export function createOutboxTableSql(schema: string): string {
  const table = `"${schemaName(schema)}".domain_outbox`;
  return [
    `CREATE TABLE ${table} (
  seq             bigint GENERATED ALWAYS AS IDENTITY,
  id              uuid PRIMARY KEY,
  tenant_id       uuid NOT NULL,
  topic           text NOT NULL,
  message_key     text NOT NULL,
  headers         jsonb NOT NULL,
  idempotency_key text NOT NULL,
  status          text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'published', 'failed')),
  retry_count     integer NOT NULL DEFAULT 0,
  scheduled_at    timestamptz NOT NULL DEFAULT now(),
  locked_until    timestamptz,
  claim_id        uuid,
  published_at    timestamptz,
  created_at      timestamptz NOT NULL DEFAULT now(),${NEW_COLUMNS}
)`,
    ...sharedStatements(schema),
    `ALTER TABLE ${table} ENABLE ROW LEVEL SECURITY`,
    `ALTER TABLE ${table} FORCE ROW LEVEL SECURITY`,
    `CREATE POLICY tenant_isolation ON ${table}
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid)`,
  ].join(';\n--> statement-breakpoint\n').concat(';\n');
}

/** The change for a service that has the table of the generator already. */
export function upgradeOutboxTableSql(schema: string): string {
  const table = `"${schemaName(schema)}".domain_outbox`;
  const columns = NEW_COLUMNS.trim()
    .split(',\n')
    .map((column) => `ADD COLUMN IF NOT EXISTS ${column.trim().replaceAll(/\s+/g, ' ')}`);
  return [
    `ALTER TABLE ${table} ${columns.join(', ')}, ALTER COLUMN payload DROP NOT NULL`,
    // Rows from before, and those an older copy still writes, have no value. The sender reads their payload; an
    // UPDATE here would see no row under an ordinary account, because of the row rules, and say nothing.
    ...sharedStatements(schema),
    `DROP INDEX IF EXISTS "${schema}".domain_outbox_idempotency_key_unique`,
  ].join(';\n--> statement-breakpoint\n').concat(';\n');
}

function sharedStatements(schema: string): readonly string[] {
  const table = `"${schema}".domain_outbox`;
  return [
    `CREATE UNIQUE INDEX IF NOT EXISTS domain_outbox_tenant_idempotency_idx ON ${table} (tenant_id, idempotency_key)`,
    `CREATE INDEX IF NOT EXISTS domain_outbox_waiting_idx ON ${table} (tenant_id, message_key, seq) WHERE status = 'pending'`,
    `CREATE INDEX IF NOT EXISTS domain_outbox_oldest_idx ON ${table} (created_at) WHERE status = 'pending'`,
  ];
}

/**
 * The rights of the two accounts. The service adds events and reads its own; it cannot say that one was sent.
 * The sender sees the rows of all tenants in this one table and changes only the columns of sending.
 */
export function outboxGrantsSql(schema: string, service: string, sender: string): string {
  const table = `"${schemaName(schema)}".domain_outbox`;
  for (const role of [service, sender]) {
    if (!SCHEMA.test(role)) throw new Error('invalid name of a database account');
  }
  return [
    `REVOKE ALL ON ${table} FROM "${service}", "${sender}"`,
    `GRANT USAGE ON SCHEMA "${schema}" TO "${service}", "${sender}"`,
    `GRANT SELECT, INSERT ON ${table} TO "${service}"`,
    `GRANT SELECT, UPDATE (${SENDER_COLUMNS.join(', ')}) ON ${table} TO "${sender}"`,
    `DROP POLICY IF EXISTS sender ON ${table}`,
    `CREATE POLICY sender ON ${table} TO "${sender}" USING (true) WITH CHECK (true)`,
  ].join(';\n').concat(';\n');
}

export const SENDER_COLUMNS = [
  'status',
  'retry_count',
  'scheduled_at',
  'locked_until',
  'claim_id',
  'published_at',
  'failure_code',
  'held',
  'resent_by',
  'resent_at',
] as const;
