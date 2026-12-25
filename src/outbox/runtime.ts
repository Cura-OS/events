import type { EventCatalog } from './define-event';
import { KafkaMessageSender, kafkaSettingsFrom } from './kafka';
import type { SqlExecutor } from './outbox';
import { OutboxSender, type OutboxLogger, type OutboxSenderOptions } from './sender';

export interface OutboxSenderRuntime {
  /** Undefined when sending is switched off. The events are kept then. */
  readonly sender: OutboxSender | undefined;
  close(): Promise<void>;
}

/**
 * Starts the sending of a service, or refuses with the reason. There is no way to run without it by mistake:
 * only `CURAOS_OUTBOX_RELAY=off`, in so many words, keeps the events without sending them.
 */
export async function startOutboxSender(input: {
  readonly env: NodeJS.ProcessEnv;
  readonly schema: string;
  readonly clientId: string;
  readonly catalog: EventCatalog;
  /** Opens the connection of the account that sends. Called only when it is needed. */
  readonly connect: (url: string) => { readonly db: SqlExecutor; close(): Promise<void> };
  readonly options?: OutboxSenderOptions;
}): Promise<OutboxSenderRuntime> {
  const logger: OutboxLogger = input.options?.logger ?? console;
  const mode = input.env.CURAOS_OUTBOX_RELAY?.trim().toLowerCase() || 'poller';
  if (mode === 'off') {
    logger.error(`[outbox] ${input.schema}: sending is switched off, the events are kept and wait`);
    return { sender: undefined, close: async () => undefined };
  }
  if (mode !== 'poller') throw new Error('CURAOS_OUTBOX_RELAY is either poller or off');
  const url = input.env.OUTBOX_SENDER_DATABASE_URL?.trim();
  if (!url) {
    throw new Error('the service cannot send its events, OUTBOX_SENDER_DATABASE_URL is missing');
  }
  const settings = kafkaSettingsFrom(input.env, input.clientId);
  const connection = input.connect(url);
  const sender = new OutboxSender(
    connection.db,
    input.schema,
    input.catalog,
    new KafkaMessageSender(settings),
    input.options,
  );
  try {
    await sender.assertAccount();
  } catch (error) {
    await connection.close();
    throw error;
  }
  sender.start();
  return {
    sender,
    close: async () => {
      await sender.stop();
      await connection.close();
    },
  };
}
