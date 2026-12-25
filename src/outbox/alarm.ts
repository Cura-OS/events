import type { OutboxLogger } from './sender';

export interface AlarmOptions {
  /** From this age of the oldest waiting message on, an error is logged at each look. */
  readonly alarmAfterSeconds?: number;
  readonly alarmEveryMs?: number;
}

export interface Waiting {
  readonly oldestWaitingSeconds: number | null;
  /** Given up messages that hold others up until a person decides. */
  readonly holding: number;
}

/**
 * Rings when messages wait too long, for whatever reason: a mistake in the code, a database that is away or a
 * round that never ends. It has a timer of its own, so that it still rings when the work itself stands still.
 */
export class WaitingAlarm {
  private readonly after: number;
  private readonly every: number;
  private timer: ReturnType<typeof setInterval> | undefined;
  private current: Promise<void> | undefined;

  constructor(
    private readonly name: string,
    private readonly waiting: () => Promise<Waiting>,
    private readonly logger: OutboxLogger,
    options: AlarmOptions,
  ) {
    this.after = options.alarmAfterSeconds ?? 300;
    this.every = options.alarmEveryMs ?? 60_000;
    if (!(this.after > 0 && this.every > 0)) throw new Error('the alarm needs times above zero');
  }

  start(): void {
    if (this.timer) return;
    this.timer = setInterval(() => {
      this.current ??= this.look().finally(() => {
        this.current = undefined;
      });
    }, this.every);
    this.timer.unref?.();
  }

  async stop(): Promise<void> {
    clearInterval(this.timer);
    this.timer = undefined;
    await this.current;
  }

  private async look(): Promise<void> {
    try {
      const { oldestWaitingSeconds: oldest, holding } = await this.waiting();
      if (oldest !== null && oldest >= this.after) {
        this.logger.error(`${this.name}: ALARM, the oldest message waits for ${Math.floor(oldest)} seconds`);
      }
      if (holding > 0) this.logger.error(`${this.name}: ALARM, ${holding} given up messages hold their key until somebody decides`);
    } catch (error) {
      this.logger.error(`${this.name}: ALARM, nobody can see what waits (${errorName(error)})`);
    }
  }
}

/** The name of a kind of error, like TypeError. Anything else could repeat what stands in the event. */
export function errorName(error: unknown): string {
  if (!(error instanceof Error)) return 'unknown';
  return /^[A-Z][A-Za-z]{0,50}(?:Error|Exception)$/.test(error.name) ? error.name : 'Error';
}
