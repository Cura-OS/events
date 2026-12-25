/* oxlint-disable curaos/no-raw-db-client, eslint/no-await-in-loop -- connects as the two accounts of a service and works slowly on purpose */
/** One copy of a service that receives, as a process of its own. It is slow, so a test can kill it at work. */
import { setTimeout as sleep } from 'node:timers/promises';
import { drizzle } from 'drizzle-orm/node-postgres';
import { Pool } from 'pg';
import { on } from '../../src/inbox';
import { orderMoved } from '../outbox/setup';
import { effect, receiverOn } from './setup';

const [senderUrl, serviceUrl, name] = process.argv.slice(2) as [string, string, string];
const receiver = receiverOn(
  { senderUrl, serviceUrl, open: (url) => ({ db: drizzle(new Pool({ connectionString: url })) as never, pool: undefined as never }) },
  {
    batch: 5,
    handlerMs: 700,
    handlers: [
      on(orderMoved, async (event, tx) => {
        await effect(name)(event, tx);
        await sleep(20);
      }),
    ],
  },
);
process.stdout.write('ready\n');
for (;;) {
  await receiver.workAll();
  await sleep(50);
}
