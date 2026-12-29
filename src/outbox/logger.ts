/** Where the outbox and the inbox report what a person has to look at. `console` fits. */
export interface OutboxLogger {
  error(message: string): void;
}
