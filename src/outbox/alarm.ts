import { metrics, type ObservableCallback, type ObservableGauge } from '@opentelemetry/api';
import type { OutboxLogger } from './sender';

export interface AlarmOptions {
  /** From this age of the oldest waiting message on, an error is logged at each look. */
  readonly alarmAfterSeconds?: number;
  readonly alarmEveryMs?: number;
  /** A look without an answer for so long is one that failed. */
  readonly alarmLookMs?: number;
}

export interface Waiting {
  readonly oldestWaitingSeconds: number | null;
  /** Given up messages that hold others up until a person decides. */
  readonly holding: number;
  /** Topics of events that nobody declared or named. They stay and hold nobody up. */
  readonly undeclared?: readonly string[];
  readonly lastGoodRound: Date | null;
}

class LookTimeoutError extends Error {
  override readonly name = 'LookTimeoutError';
}

/**
 * Rings when messages wait too long, for whatever reason: a mistake in the code, a database that is away or a
 * round that never ends. It has a timer of its own, so that it still rings when the work itself stands still.
 * It logs the word ALARM and measures. While the table cannot be read it measures nothing: a number that is
 * missing has to ring as well.
 */
export class WaitingAlarm {
  private readonly after: number;
  private readonly every: number;
  private readonly longest: number;
  private timer: ReturnType<typeof setInterval> | undefined;
  private current: Promise<void> | undefined;
  private asked: Promise<Waiting> | undefined;
  private last: Waiting | undefined;
  private readonly gauges: readonly (readonly [ObservableGauge, ObservableCallback])[];

  constructor(
    private readonly name: string,
    private readonly labels: { readonly direction: 'in' | 'out'; readonly name: string },
    private readonly waiting: () => Promise<Waiting>,
    private readonly logger: OutboxLogger,
    options: AlarmOptions,
  ) {
    this.after = options.alarmAfterSeconds ?? 300;
    this.every = options.alarmEveryMs ?? 60_000;
    this.longest = options.alarmLookMs ?? 10_000;
    if (!(this.after > 0 && this.every > 0 && this.longest > 0)) throw new Error('the alarm needs times above zero');
    const meter = metrics.getMeter('@curaos/events');
    const gauge = (metric: string, description: string, read: (last: Waiting) => number) =>
      [
        meter.createObservableGauge(metric, { description }),
        ((result) => {
          if (this.last) result.observe(read(this.last), this.labels);
        }) as ObservableCallback,
      ] as const;
    this.gauges = [
      gauge('curaos_event_oldest_waiting_seconds', 'Age of the oldest event that waits, 0 when none does', (last) => last.oldestWaitingSeconds ?? 0),
      gauge('curaos_event_holding', 'Given up events that hold others up until a person decides', (last) => last.holding),
      gauge('curaos_event_last_good_round_timestamp_seconds', 'When all that was due worked, 0 when not since the start', (last) => (last.lastGoodRound?.getTime() ?? 0) / 1_000),
    ];
  }

  start(): void {
    if (this.timer) return;
    const look = (): void => {
      this.current ??= this.look().finally(() => {
        this.current = undefined;
      });
    };
    for (const [gauge, read] of this.gauges) gauge.addCallback(read);
    this.timer = setInterval(look, this.every);
    look();
    this.timer.unref?.();
  }

  async stop(): Promise<void> {
    clearInterval(this.timer);
    this.timer = undefined;
    for (const [gauge, read] of this.gauges) gauge.removeCallback(read);
    await this.current;
  }

  /**
   * One question at a time, so that not each look takes one more connection from the work. The answer to an
   * earlier one is old by now and is not believed.
   */
  private async ask(look: { readonly isOver: boolean }): Promise<Waiting> {
    // oxlint-disable-next-line eslint/no-await-in-loop -- waits for its turn, and another one may have taken it meanwhile
    while (this.asked) await this.asked.catch(() => undefined);
    if (look.isOver) throw new LookTimeoutError();
    this.asked = this.waiting().finally(() => {
      this.asked = undefined;
    });
    return this.asked;
  }

  private async look(): Promise<void> {
    let limit: ReturnType<typeof setTimeout> | undefined;
    const look = { isOver: false };
    try {
      // A database that stands still gives no error.
      const silence = new Promise<never>((_, reject) => {
        limit = setTimeout(() => reject(new LookTimeoutError()), this.longest);
      });
      this.last = await Promise.race([this.ask(look), silence]);
      const { oldestWaitingSeconds: oldest, holding, undeclared = [] } = this.last;
      if (oldest !== null && oldest >= this.after) {
        this.logger.error(`${this.name}: ALARM, the oldest message waits for ${Math.floor(oldest)} seconds`);
      }
      if (holding > 0) this.logger.error(`${this.name}: ALARM, ${holding} given up messages hold their key until somebody decides`);
      if (undeclared.length > 0) {
        this.logger.error(`${this.name}: ALARM, events are kept because nobody has said that they may go out: ${undeclared.join(', ')}`);
      }
    } catch (error) {
      this.last = undefined;
      this.logger.error(`${this.name}: ALARM, nobody can see what waits (${errorName(error)})`);
    } finally {
      look.isOver = true;
      clearTimeout(limit);
    }
  }
}

/** The name of a kind of error, like TypeError. Anything else could repeat what stands in the event. */
export function errorName(error: unknown): string {
  if (!(error instanceof Error)) return 'unknown';
  return /^[A-Z][A-Za-z]{0,50}(?:Error|Exception)$/.test(error.name) ? error.name : 'Error';
}
