import { setTimeout as sleep } from 'node:timers/promises';
import { Kafka, type Consumer, type EachBatchPayload } from 'kafkajs';
import { kafkaOptions, type KafkaSettings } from '../outbox/kafka';
import type { OutboxLogger } from '../outbox/sender';
import type { KafkaRecord } from './message';
import { codeOf } from './receiver';

export interface KafkaIntakeOptions {
  readonly settings: KafkaSettings;
  /** The group in Kafka. Copies of a service share it. */
  readonly groupId: string;
  readonly topics: readonly string[];
  /** Resolves when the messages are safe. Until then Kafka keeps them for this group. */
  readonly take: (records: readonly KafkaRecord[]) => Promise<void>;
  readonly logger?: OutboxLogger;
  readonly maxWaitMs?: number;
}

const STEP_MS = 1_000;

/**
 * Brings messages from Kafka into the table. It tells Kafka that it has them only after they are safe, and
 * while the database is away it waits, without limit, and keeps its place in the group.
 */
export class KafkaIntake {
  private readonly consumer: Consumer;
  private readonly logger: OutboxLogger;
  private readonly maxWaitMs: number;
  private stopped = false;
  private running: Promise<void> | undefined;
  private heard: Date | null = null;

  constructor(private readonly options: KafkaIntakeOptions) {
    this.logger = options.logger ?? console;
    this.maxWaitMs = options.maxWaitMs ?? 30_000;
    this.consumer = new Kafka(kafkaOptions(options.settings)).consumer({
      groupId: options.groupId,
      allowAutoTopicCreation: false,
      sessionTimeout: 30_000,
      heartbeatInterval: 3_000,
      // Five tries take a few seconds, then it is said aloud and begins again. Without the restart kafkajs stops
      // for good after some errors, and nobody would notice.
      retry: { initialRetryTime: 100, retries: 5, restartOnFailure: async () => !this.stopped },
    });
    const heard = (): void => {
      this.heard = new Date();
    };
    this.consumer.on(this.consumer.events.GROUP_JOIN, heard);
    this.consumer.on(this.consumer.events.HEARTBEAT, heard);
    this.consumer.on(this.consumer.events.CRASH, ({ payload }) => {
      this.logger.error(`[inbox] ${options.groupId}: the connection to Kafka broke (${payload.error.name})`);
      if (!payload.restart && !this.stopped) this.running = this.run();
    });
  }

  /** When Kafka last answered as a member of the group. Null before the first time. */
  get lastAnswer(): Date | null {
    return this.heard;
  }

  /** Does not wait for Kafka. A service starts and works without it. */
  start(): void {
    this.running ??= this.run();
  }

  async stop(): Promise<void> {
    this.stopped = true;
    await this.running;
    await this.consumer.disconnect().catch(() => undefined);
  }

  private async run(): Promise<void> {
    for (let failures = 0; !this.stopped; failures += 1) {
      try {
        // oxlint-disable-next-line eslint/no-await-in-loop -- one try after the other
        await this.consumer.connect();
        // The first start of a group begins with the oldest message, so nothing is passed over.
        // oxlint-disable-next-line eslint/no-await-in-loop -- as above
        await this.consumer.subscribe({ topics: [...this.options.topics], fromBeginning: true });
        // oxlint-disable-next-line eslint/no-await-in-loop -- as above
        await this.consumer.run({
          autoCommit: false,
          eachBatchAutoResolve: false,
          eachBatch: (payload) => this.batch(payload),
        });
        return;
      } catch (error) {
        const name = error instanceof Error ? error.name : 'unknown';
        this.logger.error(`[inbox] ${this.options.groupId}: Kafka cannot be reached (${name})`);
        // oxlint-disable-next-line eslint/no-await-in-loop -- as above
        await this.pause(failures);
      }
    }
  }

  private async batch(payload: EachBatchPayload): Promise<void> {
    const { batch, heartbeat, isRunning, isStale, resolveOffset } = payload;
    const records = batch.messages.map(
      ({ offset, key, value, headers }): KafkaRecord => ({
        topic: batch.topic,
        partition: batch.partition,
        offset,
        key,
        value,
        headers: headers ?? {},
      }),
    );
    for (let failures = 0; ; failures += 1) {
      if (this.stopped || !isRunning() || isStale()) return;
      try {
        // oxlint-disable-next-line eslint/no-await-in-loop -- the next batch may only follow this one
        await this.options.take(records);
        break;
      } catch (error) {
        this.logger.error(
          `[inbox] ${this.options.groupId}: messages cannot be stored and wait in Kafka (${codeOf(error)})`,
        );
        // oxlint-disable-next-line eslint/no-await-in-loop -- as above
        await this.pause(failures, heartbeat);
      }
    }
    const last = batch.lastOffset();
    await this.consumer.commitOffsets([
      { topic: batch.topic, partition: batch.partition, offset: (BigInt(last) + 1n).toString() },
    ]);
    resolveOffset(last);
    await heartbeat();
  }

  private async pause(failures: number, heartbeat?: () => Promise<void>): Promise<void> {
    const until = Date.now() + Math.min(STEP_MS * 2 ** Math.min(failures, 6), this.maxWaitMs);
    while (!this.stopped && Date.now() < until) {
      // oxlint-disable-next-line eslint/no-await-in-loop -- in steps, so a stop does not have to wait
      await sleep(Math.min(STEP_MS, Math.max(until - Date.now(), 1)));
      // oxlint-disable-next-line eslint/no-await-in-loop -- as above
      await heartbeat?.();
    }
  }
}
