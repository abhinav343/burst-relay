import { lasted, rows, state, uptime } from "./record.js";

const $ = (id) => document.getElementById(id);
const el = (tag, props, ...kids) => { const e = Object.assign(document.createElement(tag), props); e.append(...kids); return e; };
const dayName = (t) => new Date(t).toLocaleDateString("en-GB", { weekday: "short", day: "numeric", month: "short", timeZone: "UTC" });
const clock = (t) => new Date(t).toISOString().slice(11, 16);
const num = (n) => n.toLocaleString("en-GB");

const MARK = {
  up: (x) => `<rect x="${x + 3}" y="2" width="4" height="24" fill="currentColor"/>`,
  down: (x) => `<rect class="trouble" x="${x}" y="0" width="10" height="28"/><path d="M${x} 0h10M${x} 28h10" stroke="#07150d" stroke-width="5"/>`,
  missing: (x) => `<rect x="${x + 3}" y="12" width="4" height="4" fill="currentColor"/>`,
  before: () => "", after: () => "",
};

const WORDS = { up: "Up", down: "Down", unknown: "Not checked" };

function inWords(s) {
  const when = `${dayName(s.from)}, ${clock(s.at ?? s.from)} UTC: `;
  return when + { up: `up, and answered in ${num(s.ms)} ms`, down: "down", missing: "nobody looked", before: "before the first check", after: "still to come" }[s.is];
}

function draw(rec) {
  const now = Date.now(), is = state(rec, now), last = rec.checks?.at(-1);
  document.body.dataset.is = is;
  $("word").textContent = WORDS[is];
  const open = rec.outages?.at(-1);
  $("says").textContent = !last ? "Nobody has checked the relay yet."
    : is === "up" ? `My relay is hearing NASA's alerts. Last checked ${lasted(now - Date.parse(last[0]))} ago.`
    : is === "down" ? `The check says: ${open.why}. It has been like this for ${lasted(now - Date.parse(open.from))}.`
    : `The last check was ${lasted(now - Date.parse(last[0]))} ago, so I can't say how the relay is now.`;
  if (!last) return;

  const list = rows(rec, now);
  $("drum").hidden = $("numbers").hidden = false;
  document.querySelector(".days").replaceChildren(...list.map((r) => {
    const line = el("div", { className: "day" }, el("span", {}, dayName(r.day)));
    const note = r.made ? `${r.up} of ${r.made} up` : "";
    line.insertAdjacentHTML("beforeend", `<svg viewBox="0 0 960 28" preserveAspectRatio="none" role="img" aria-label="${r.made ? `${r.made} checks, ${r.up} found it up` : "no checks"}">${r.slots.map((s, i) => MARK[s.is](i * 10)).join("")}</svg>`);
    line.append(el("span", { className: r.up < r.made ? "bad" : "" }, note));
    const svg = line.querySelector("svg");
    svg.addEventListener("pointermove", (e) => {
      const box = svg.getBoundingClientRect();
      $("pick").textContent = inWords(r.slots[Math.min(95, Math.max(0, Math.floor((e.clientX - box.left) / box.width * 96)))]);
    });
    svg.addEventListener("pointerleave", () => { $("pick").textContent = ""; });
    return line;
  }));

  const u = uptime(rec, now), skipped = u.planned - u.made;
  $("numbers-h").textContent = `${u.percent}% of checks found it up`;
  $("sum").textContent = `That is ${num(u.up)} of ${num(u.made)} checks in the last 30 days, or since ${dayName(rec.started)} if that is shorter.`
    + (skipped ? ` Another ${num(skipped)} should have run and didn't. I count those as neither up nor down.` : "");
  const fill = (id, lines) => document.querySelector(`#${id} tbody`).replaceChildren(...lines.map((cells) => el("tr", {}, ...cells.map((c, i) => el(i ? "td" : "th", i ? {} : { scope: "row" }, c)))));
  const outages = [...rec.outages ?? []].reverse();
  $("never").hidden = outages.length > 0;
  $("outages").hidden = !outages.length;
  fill("outages", outages.map((o) => [`${dayName(o.from)}, ${clock(Date.parse(o.from))}`, lasted((o.to ? Date.parse(o.to) : now) - Date.parse(o.from)) + (o.to ? "" : " so far"), o.why]));
  fill("days", Object.entries(rec.days).reverse().map(([d, [made, up]]) => [dayName(d), num(made), num(up)]));
}

async function load() {
  try {
    const r = await fetch(document.body.dataset.record, { cache: "no-cache" });
    if (!r.ok && r.status !== 404) throw new Error(`GitHub answered ${r.status}`);
    draw(r.ok ? await r.json() : {});
  } catch (e) {
    document.body.dataset.is = "unknown";
    $("word").textContent = WORDS.unknown;
    $("says").textContent = `I could not read the record: ${e.message}. Try again in a minute.`;
  }
}
load();
setInterval(load, 5 * 60e3);
