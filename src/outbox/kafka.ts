import { Kafka, logLevel, type KafkaConfig, type Producer } from 'kafkajs';

export interface OutboxMessage {
  readonly topic: string;
  readonly key: string;
  readonly value: string;
  readonly headers: Readonly<Record<string, string>>;
}

export interface MessageSender {
  /** Returns only when Kafka has the message on all replicas that are in sync. */
  send(message: OutboxMessage): Promise<void>;
  close(): Promise<void>;
}

export interface KafkaSettings {
  readonly brokers: readonly string[];
  readonly clientId: string;
  readonly ssl?: { readonly ca: readonly string[] };
  readonly sasl?: { readonly username: string; readonly password: string };
}

const REQUIRED = ['KAFKA_BROKERS', 'KAFKA_USERNAME', 'KAFKA_PASSWORD', 'KAFKA_CA'] as const;

/** All or nothing: half a set of settings is a mistake, and no settings are one too. Names what is missing. */
export function kafkaSettingsFrom(env: NodeJS.ProcessEnv, clientId: string): KafkaSettings {
  const missing = REQUIRED.filter((name) => !env[name]?.trim());
  if (missing.length > 0) {
    throw new Error(`the service cannot reach Kafka, these settings are missing: ${missing.join(', ')}`);
  }
  return {
    clientId,
    brokers: env.KAFKA_BROKERS!.split(',')
      .map((broker) => broker.trim())
      .filter(Boolean),
    ssl: { ca: [env.KAFKA_CA!] },
    sasl: { username: env.KAFKA_USERNAME!.trim(), password: env.KAFKA_PASSWORD!.trim() },
  };
}

export function kafkaOptions(settings: KafkaSettings): KafkaConfig {
  return {
    clientId: settings.clientId,
    brokers: [...settings.brokers],
    // The library writes no log of its own: kafkajs would print what it could not send.
    logLevel: logLevel.NOTHING,
    connectionTimeout: 5_000,
    requestTimeout: 10_000,
    retry: { retries: 2, initialRetryTime: 200, maxRetryTime: 2_000 },
    ...(settings.ssl ? { ssl: { ca: [...settings.ssl.ca] } } : {}),
    ...(settings.sasl ? { sasl: { mechanism: 'scram-sha-512' as const, ...settings.sasl } } : {}),
  };
}

export class KafkaMessageSender implements MessageSender {
  private readonly producer: Producer;
  private connected: Promise<void> | undefined;

  constructor(settings: KafkaSettings) {
    this.producer = new Kafka(kafkaOptions(settings)).producer({ idempotent: true, maxInFlightRequests: 1, allowAutoTopicCreation: false });
  }

  async send(message: OutboxMessage): Promise<void> {
    const attempt = (this.connected ??= this.producer.connect());
    try {
      await attempt;
    } catch (error) {
      if (this.connected === attempt) this.connected = undefined;
      throw error;
    }
    await this.producer.send({
      topic: message.topic,
      acks: -1,
      messages: [{ key: message.key, value: message.value, headers: { ...message.headers } }],
    });
  }

  async close(): Promise<void> {
    if (!this.connected) return;
    await this.connected.catch(() => undefined);
    await this.producer.disconnect();
  }
}

/** Reasons that lie in the message itself. Everything else is Kafka being away or a wrong setting, and waits. */
const REFUSED_FOR_GOOD: ReadonlySet<string> = new Set([
  'MESSAGE_TOO_LARGE',
  'RECORD_LIST_TOO_LARGE',
  'INVALID_RECORD',
]);

export interface SendFailure {
  readonly forGood: boolean;
  /** A code. The text of an error can repeat the message. */
  readonly code: string;
}

export function failureOf(error: unknown): SendFailure {
  for (let cause = error, depth = 0; cause && depth < 5; depth += 1) {
    const { type, cause: next } = cause as { type?: unknown; cause?: unknown };
    if (typeof type === 'string' && /^[A-Z_]{3,64}$/.test(type)) {
      return { forGood: REFUSED_FOR_GOOD.has(type), code: type.toLowerCase() };
    }
    cause = next;
  }
  const name = (error as { name?: unknown } | null)?.name;
  return { forGood: false, code: typeof name === 'string' && /^KafkaJS\w{1,60}$/.test(name) ? name : 'no_answer' };
}
