/* oxlint-disable curaos/no-raw-db-client -- connects as the account that sends */
/** One copy of a service that sends, as a process of its own. */
import { KafkaMessageSender, OutboxSender } from '../../src/outbox';
import { BROKERS, catalog } from './setup';
import { drizzle } from 'drizzle-orm/node-postgres';
import { Pool } from 'pg';

const pool = new Pool({ connectionString: process.argv[2]! });
const sender = new OutboxSender(
  drizzle(pool) as never,
  'svc',
  catalog,
  new KafkaMessageSender({ brokers: [BROKERS!], clientId: 'copy' }),
  { batch: 5, leaseMs: 1_500 },
);
process.stdout.write('ready\n');
await sender.sendAll();
process.exit(0);
