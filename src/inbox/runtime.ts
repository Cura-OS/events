import { kafkaSettingsFrom } from '../outbox/kafka';
import type { SqlExecutor } from '../outbox/outbox';
import type { OutboxLogger } from '../outbox/sender';
import { KafkaIntake } from './kafka';
import { EventReceiver, type EventReceiverOptions, type InboxHealth } from './receiver';

export interface ReceiverHealth extends InboxHealth {
  /** When Kafka last answered. Null before the first time. */
  readonly lastAnswer: Date | null;
}

export interface EventReceiverRuntime {
  /** Undefined when receiving is switched off. Kafka keeps the messages then, as long as it keeps any. */
  readonly receiver: EventReceiver | undefined;
  health(tenantId?: string): Promise<ReceiverHealth | undefined>;
  close(): Promise<void>;
}

/**
 * Starts the receiving of a service, or refuses with the reason. Only `CURAOS_EVENT_RECEIVER=off`, in so many
 * words, starts a service that does not receive. Kafka being away is no reason to refuse.
 */
export async function startEventReceiver(input: {
  readonly env: NodeJS.ProcessEnv;
  readonly receiver: Omit<EventReceiverOptions, 'receiverDb'>;
  /** Opens the connection of the account that receives. Called only when it is needed. */
  readonly connect: (url: string) => { readonly db: SqlExecutor; close(): Promise<void> };
}): Promise<EventReceiverRuntime> {
  const { env, receiver: options } = input;
  const logger: OutboxLogger = options.logger ?? console;
  const mode = env.CURAOS_EVENT_RECEIVER?.trim().toLowerCase() || 'on';
  if (mode === 'off') {
    logger.error(`[inbox] ${options.consumer}: receiving is switched off`);
    return { receiver: undefined, health: async () => undefined, close: async () => undefined };
  }
  if (mode !== 'on') throw new Error('CURAOS_EVENT_RECEIVER is either on or off');
  const url = env.EVENT_RECEIVER_DATABASE_URL?.trim();
  if (!url) {
    throw new Error('the service cannot receive events, EVENT_RECEIVER_DATABASE_URL is missing');
  }
  const settings = kafkaSettingsFrom(env, options.consumer);
  const connection = input.connect(url);
  const receiver = new EventReceiver({ ...options, receiverDb: connection.db });
  try {
    await receiver.assertAccounts();
  } catch (error) {
    await connection.close();
    throw error;
  }
  const intake = new KafkaIntake({
    settings,
    groupId: receiver.consumer,
    topics: receiver.topics,
    take: (records) => receiver.take(records),
    logger,
  });
  receiver.start();
  intake.start();
  return {
    receiver,
    health: async (tenantId) => ({ ...(await receiver.health(tenantId)), lastAnswer: intake.lastAnswer }),
    close: async () => {
      await intake.stop();
      await receiver.stop();
      await connection.close();
    },
  };
}
