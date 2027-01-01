// What the status page says about the record. Run with: node --test e2e/status.test.mjs
import assert from "node:assert/strict";
import test from "node:test";
import { DAYS, lasted, rows, state, uptime } from "../site/record.js";

const at = (s) => new Date(s + ":00Z");
const now = at("2027-01-06T01:00");
const rec = {
  started: "2027-01-05T10:07Z",
  checks: [["2027-01-05T10:07Z", 1, 120], ["2027-01-05T10:22Z", 0, 0], ["2027-01-05T10:29Z", 1, 90], ["2027-01-05T10:52Z", 1, 100], ["2027-01-06T00:52Z", 1, 110]],
  days: { "2027-01-05": [4, 3], "2027-01-06": [1, 1] },
  outages: [],
};

test("today comes first and every day has 96 places", () => {
  const r = rows(rec, now);
  assert.equal(r.length, DAYS);
  assert.deepEqual(r.slice(0, 3).map((x) => x.day), ["2027-01-06", "2027-01-05", "2027-01-04"]);
  assert.ok(r.every((x) => x.slots.length === 96));
});

test("a check that did not run is missing, never up", () => {
  const [today, first, before] = rows(rec, now);
  const kinds = (x, from, to) => x.slots.slice(from, to).map((s) => s.is);
  // 10:00 up, 10:15 down (it was also up in the same quarter: the worse one counts), 10:30 never ran, 10:45 up
  assert.deepEqual(kinds(first, 39, 45), ["before", "up", "down", "missing", "up", "missing"]);
  assert.deepEqual(kinds(today, 2, 6), ["missing", "up", "after", "after"]); // it is 01:00, so that quarter has only begun
  assert.ok(before.slots.every((s) => s.is === "before"));
  assert.deepEqual([first.made, first.up, today.made, before.made], [4, 3, 1, 0]);
});

test("uptime rests on the checks that ran and says how many did not", () => {
  const u = uptime(rec, now);
  assert.deepEqual([u.made, u.up, u.percent], [5, 4, "80.00"]);
  assert.equal(u.planned, 60); // from 10:07 to 01:00 there are 14 h 53 min: 60 quarters begun
});

test("uptime is never rounded up to 100", () => {
  const days = { "2027-01-05": [30000, 29999] };
  assert.equal(uptime({ ...rec, days }, now).percent, "99.99");
  assert.equal(uptime({ ...rec, days: { "2027-01-05": [7, 7] } }, now).percent, "100");
});

test("only the last 30 days count", () => {
  const days = { "2026-12-07": [96, 0], "2026-12-08": [96, 96], "2027-01-06": [4, 4] };
  const u = uptime({ ...rec, started: "2026-12-01T00:00Z", days }, now);
  assert.deepEqual([u.made, u.up], [100, 100]);
  assert.equal(u.planned, 29 * 96 + 4 + 1);
});

test("old news is not news", () => {
  assert.equal(state(rec, now), "up");
  assert.equal(state({ ...rec, checks: [["2027-01-06T00:52Z", 0, 0]] }, now), "down");
  assert.equal(state(rec, at("2027-01-06T02:23")), "unknown");
  assert.equal(state({}, now), "unknown");
  assert.equal(uptime({}, now), null);
});

test("how long it lasted", () => {
  assert.equal(lasted(15 * 60e3), "15 minutes");
  assert.equal(lasted(60 * 60e3), "1 hour");
  assert.equal(lasted(135 * 60e3), "2 hours 15 minutes");
  assert.equal(lasted(50 * 3600e3), "2 days 2 hours");
});
