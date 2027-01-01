// Reads the record that scripts/outside_check.py keeps. No page in here, so
// that the tests can use it.

export const DAYS = 8;
const SLOT = 15 * 60e3, DAY = 24 * 3600e3;
const STALE = 90 * 60e3; // GitHub is often late, but not this late

const dayOf = (t) => new Date(t).toISOString().slice(0, 10);

// One row for each of the last days, today first, with 96 quarters of an hour.
// A quarter is up, down, missing (nobody looked), before or after.
export function rows(rec, now) {
  const today = Date.parse(dayOf(now));
  const started = rec.started ? Date.parse(rec.started) : Infinity;
  const out = Array.from({ length: DAYS }, (_, i) => {
    const start = today - i * DAY;
    const [made, up] = rec.days?.[dayOf(start)] ?? [0, 0];
    return { day: dayOf(start), made, up, slots: Array.from({ length: 96 }, (_, n) => {
      const from = start + n * SLOT;
      return { from, is: from + SLOT <= started ? "before" : from + SLOT > now ? "after" : "missing" };
    }) };
  });
  for (const [at, up, ms] of rec.checks ?? []) {
    const t = Date.parse(at), row = out[(today - Date.parse(dayOf(t))) / DAY];
    const slot = row?.slots[Math.floor((t % DAY) / SLOT)];
    if (slot && slot.is !== "down") Object.assign(slot, { at: t, ms, is: up ? "up" : "down" });
  }
  return out;
}

// The last 30 days. Null if nobody has looked yet.
export function uptime(rec, now) {
  const first = Date.parse(dayOf(now)) - 29 * DAY;
  let made = 0, up = 0;
  for (const [day, [m, u]] of Object.entries(rec.days ?? {})) if (Date.parse(day) >= first) { made += m; up += u; }
  if (!made) return null;
  const planned = Math.floor((now - Math.max(first, Date.parse(rec.started))) / SLOT) + 1;
  return { made, up, planned: Math.max(planned, made), percent: up === made ? "100" : (Math.floor(up / made * 1e4) / 100).toFixed(2) };
}

export function state(rec, now) {
  const last = rec.checks?.at(-1);
  if (!last || now - Date.parse(last[0]) > STALE) return "unknown";
  return last[1] ? "up" : "down";
}

export function lasted(ms) {
  const m = Math.round(ms / 60e3), n = (v, word) => `${v} ${word}${v === 1 ? "" : "s"}`;
  const [d, h, r] = [Math.floor(m / 1440), Math.floor(m / 60) % 24, m % 60];
  return [d && n(d, "day"), h && n(h, "hour"), !d && r && n(r, "minute")].filter(Boolean).join(" ") || "less than a minute";
}
