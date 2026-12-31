// The four ways of reading, as rules. This is what the toy on the page draws.
// The measured results come from the real programs, not from here.

export const WAYS = ["quick-start", "fixed-name", "commit-after", "burst-relay"];

// Lane follows one way of reading. Times are in milliseconds and only move
// forward. log is shared: the alerts the broker has, by number.
export class Lane {
  constructor(way, log, { work, timer }) {
    Object.assign(this, { way, log, work, timer });
    this.done = new Map(); // alert -> how often it was handled
    this.next = log.length; // the next alert this program will ask for
    this.committed = log.length; // where Kafka thinks it is
    this.busy = null; // {id, until}
    this.stored = []; // burst-relay only: saved and not confirmed yet
    this.on = true;
    this.lastCommit = 0;
    this.skipped = new Set(); // passed over for good
  }

  finish(id) { this.done.set(id, (this.done.get(id) ?? 0) + 1); }

  power(on, now) {
    if (on === this.on) return;
    this.on = on;
    if (!on) {
      // The receiver is another computer. It finishes, but the answer is lost.
      if (this.way === "burst-relay") { if (this.busy) this.finish(this.busy.id); }
      this.busy = null;
      return;
    }
    const from = this.next;
    this.next = this.way === "quick-start" ? this.log.length : this.committed;
    this.lastCommit = now;
    for (let id = 0; id < this.next; id++) if (!this.done.has(id) && !this.stored.includes(id) && id >= (this.first ?? 0)) this.skipped.add(id);
    return from;
  }

  step(now) {
    if (!this.on) return;
    if (this.busy && now >= this.busy.until) {
      const { id } = this.busy;
      this.finish(id);
      this.busy = null;
      if (this.way === "commit-after") this.committed = id + 1;
      if (this.way === "burst-relay") this.stored = this.stored.filter((x) => x !== id);
    }
    if (this.way === "burst-relay") {
      // Saving takes no noticeable time. Kafka is told once it is saved.
      while (this.next < this.log.length) { this.stored.push(this.next++); this.committed = this.next; }
      if (!this.busy && this.stored.length) this.busy = { id: this.stored[0], until: now + this.work };
      return;
    }
    if (!this.busy && this.next < this.log.length) this.busy = { id: this.next++, until: now + this.work };
    // The timer tells Kafka about every alert that was handed over, done or not.
    if (this.way === "fixed-name" && now - this.lastCommit >= this.timer) { this.committed = this.next; this.lastCommit = now; }
  }

  // state says how one alert is doing: waiting, working, once, twice or lost.
  state(id) {
    if (this.busy?.id === id) return "working";
    const n = this.done.get(id) ?? 0;
    if (n) return n > 1 ? "twice" : "once";
    return this.skipped.has(id) ? "lost" : "waiting";
  }

  count() {
    let lost = 0, twice = 0;
    for (let id = this.first ?? 0; id < this.log.length; id++) {
      const s = this.state(id);
      if (s === "lost") lost++;
      if ((this.done.get(id) ?? 0) > 1) twice++;
    }
    return { lost, twice };
  }
}
