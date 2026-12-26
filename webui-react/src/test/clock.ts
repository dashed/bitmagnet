/** The time for `setTimeout`. A timer only ends when it is told to, in any order. */
export class Clock {
  private lastId = 0;
  private readonly timers = new Map<number, { delay: number; run: () => void }>();

  /** From here on, everybody who sets a timer gets one of this clock. */
  install() {
    globalThis.setTimeout = ((run: () => void, delay = 0) => {
      this.lastId += 1;
      this.timers.set(this.lastId, { delay, run });

      return this.lastId;
    }) as unknown as typeof setTimeout;
    globalThis.clearTimeout = ((id: number) => {
      this.timers.delete(id);
    }) as typeof clearTimeout;
  }

  /** Runs what doesn't wait for any time, and says whether there was something. */
  runDue() {
    const due = [...this.timers].filter(([, { delay }]) => delay <= 0);

    return due.map(([id]) => this.end(id)).includes(true);
  }

  /** The newest timer with this delay that is still running. */
  newest(delay: number): number | undefined {
    return [...this.timers].findLast(([, timer]) => timer.delay === delay)?.[0];
  }

  /** The time of this timer is up. `false` if there is no such timer any more. */
  end(id: number | undefined): boolean {
    const timer = id === undefined ? undefined : this.timers.get(id);

    if (id === undefined || !timer) {
      return false;
    }

    this.timers.delete(id);
    timer.run();

    return true;
  }
}
