/**
 * The waits between attempts to connect that fail in a row: none before the
 * second, then `BACKOFF_MIN_MS`, twice as long after every failed one, up to
 * `BACKOFF_MAX_MS`. The Rust client's are the same.
 */
export const BACKOFF_MIN_MS = 100;
export const BACKOFF_MAX_MS = 5_000;

export class Backoff {
  private ms: number;
  /** When the next attempt may be made, by `performance.now()`: the wall clock
   * may be set back. */
  notBefore: number;
  /** Ends the wait under way. */
  private wake: (() => void) | null;

  // Explicit rather than field initialisers: Bun's coverage counts a
  // synthesised constructor as a function it never sees run.
  constructor() {
    this.ms = BACKOFF_MIN_MS;
    this.notBefore = 0;
    this.wake = null;
  }

  /**
   * Wait until an attempt may be made, or for {@link cut}. Not unref'd: somebody
   * waits for the attempt, and the process must not end under it.
   */
  async wait(): Promise<void> {
    const ms = this.notBefore - performance.now();
    if (ms <= 0) return;
    await new Promise<void>((resolve) => {
      // Timers drop a fraction, and would end the wait before its time.
      const timer = setTimeout(resolve, Math.ceil(ms));
      this.wake = () => {
        clearTimeout(timer);
        resolve();
      };
    });
    this.wake = null;
  }

  /** An attempt failed. */
  failed(): void {
    this.notBefore = performance.now() + this.ms;
    this.ms = Math.min(this.ms * 2, BACKOFF_MAX_MS);
  }

  /** One did not. */
  succeeded(): void {
    this.ms = BACKOFF_MIN_MS;
  }

  /** Nobody wants the attempt any more. */
  cut(): void {
    this.wake?.();
  }
}
