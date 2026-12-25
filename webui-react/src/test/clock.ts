/** The time for `setTimeout`. It only goes on when it is told to. */
export class Clock {
  private now = 0;
  private lastId = 0;
  private readonly timers = new Map<number, { at: number; run: () => void }>();

  /** From here on, everybody who sets a timer gets one of this clock. */
  install() {
    globalThis.setTimeout = ((run: () => void, delay = 0) => {
      this.lastId += 1;
      this.timers.set(this.lastId, { at: this.now + delay, run });

      return this.lastId;
    }) as unknown as typeof setTimeout;
    globalThis.clearTimeout = ((id: number) => {
      this.timers.delete(id);
    }) as typeof clearTimeout;
  }

  /** Runs what is due by now, and says whether anything was. */
  runDue() {
    const due = [...this.timers].filter(([, { at }]) => at <= this.now);

    for (const [id, { run }] of due) {
      if (this.timers.delete(id)) {
        run();
      }
    }

    return due.length > 0;
  }

  goOn(milliseconds: number) {
    this.now += milliseconds;
  }
}
