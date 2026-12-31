// node --test e2e/rules.test.mjs
import test from "node:test";
import assert from "node:assert/strict";
import { Lane, WAYS } from "../site/rules.js";
import { circle, hammer, splitPath } from "../internal/web/static/sky.js";

// Sends one alert every 100 ms and cuts the power between two times.
function run({ work, timer, off, on, alerts = 40 }) {
  const log = [];
  const lanes = Object.fromEntries(WAYS.map((w) => [w, new Lane(w, log, { work, timer })]));
  for (let now = 0; now < alerts * 100 + 60 * work; now += 10) {
    if (now % 100 === 0 && log.length < alerts) log.push(now);
    if (now === off || now === on) for (const l of Object.values(lanes)) l.power(now === on, now);
    for (const l of Object.values(lanes)) l.step(now);
  }
  return Object.fromEntries(WAYS.map((w) => [w, lanes[w].count()]));
}

test("quick work", () => {
  const r = run({ work: 30, timer: 1000, off: 1990, on: 2590 });
  assert.equal(r["quick-start"].lost, 6);
  assert.equal(r["fixed-name"].lost, 0);
  assert.ok(r["fixed-name"].twice > 5);
  assert.deepEqual(r["commit-after"], { lost: 0, twice: 0 });
  assert.equal(r["burst-relay"].lost, 0);
});

test("slow work: the timer tells Kafka too early", () => {
  const r = run({ work: 500, timer: 100, off: 2250, on: 2600 });
  assert.equal(r["fixed-name"].lost, 1);
  assert.equal(r["commit-after"].lost, 0);
  assert.deepEqual(r["burst-relay"], { lost: 0, twice: 1 });
});

test("whenever it dies, the last two lose nothing", () => {
  for (let off = 500; off < 3000; off += 70) {
    for (const work of [30, 90, 400]) {
      const r = run({ work, timer: 300, off, on: off + 400 });
      assert.equal(r["commit-after"].lost + r["burst-relay"].lost, 0);
      assert.ok(r["burst-relay"].twice <= 1);
    }
  }
});

test("the map", () => {
  assert.deepEqual(hammer(0, 0).map((v) => Math.abs(v)), [0, 0]);
  assert.ok(hammer(90, 0)[0] < 0, "right ascension grows to the left");
  assert.ok(Math.abs(hammer(0, 90)[1] - Math.SQRT2) < 1e-9);
  for (const [ra, dec] of [[10, 89], [200, -45], [359, 0]]) {
    for (const [r, d] of circle(ra, dec, 12)) {
      const k = Math.PI / 180;
      const away = Math.acos(Math.sin(dec * k) * Math.sin(d * k) + Math.cos(dec * k) * Math.cos(d * k) * Math.cos((r - ra) * k)) / k;
      assert.ok(Math.abs(away - 12) < 1e-6);
    }
  }
  assert.equal(splitPath(circle(178, 0, 10).map(([r, d]) => hammer(r, d))).length, 3, "cut at the edge of the map");
});
