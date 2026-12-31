import { Lane, WAYS } from "./rules.js";

const $ = (id) => document.getElementById(id);
const settings = {
  quick: { every: 700, work: 90, timer: 4000 },
  slow: { every: 1300, work: 1000, timer: 600 },
};
const narrow = matchMedia("(max-width: 40rem)");
const marks = { waiting: "", working: "", once: "", twice: "2", lost: "×" };
const say = { waiting: "waiting", working: "being handled", once: "handled", twice: "handled twice", lost: "lost" };

let set, log, lanes, now, due, power, running = true, last = 0;

function reset() {
  set = settings[document.querySelector("[name=work]:checked").value];
  log = [];
  lanes = WAYS.map((w) => new Lane(w, log, set));
  now = 0;
  due = 300;
  turn(true);
  draw();
}

function turn(on) {
  power = on;
  for (const l of lanes) l.power(on, now);
  document.body.classList.toggle("dark", !on);
  $("plug").textContent = on ? "Pull the plug" : "Plug it in";
  $("now").textContent = on ? "All four programs are running." : "All four programs are dead. NASA keeps sending.";
}

function step(ms) {
  now += ms;
  if (now >= due) { log.push(now); due = now + set.every; }
  for (const l of lanes) l.step(now);
}

function draw() {
  const shown = narrow.matches ? 13 : 26;
  const from = Math.max(0, log.length - shown);
  for (const l of lanes) {
    const row = $("lane-" + l.way), cells = row.querySelector(".cells");
    while (cells.children.length < shown) cells.append(document.createElement("i"));
    while (cells.children.length > shown) cells.lastChild.remove();
    [...cells.children].forEach((c, i) => {
      const id = from + i, s = id < log.length ? l.state(id) : "none";
      if (c.className !== s) { c.className = s; c.textContent = marks[s] ?? ""; }
    });
    const { lost, twice } = l.count();
    const text = `${lost} lost, ${twice} twice`;
    const out = row.querySelector("output");
    if (out.textContent !== text) out.textContent = text;
    out.classList.toggle("bad", lost > 0);
    cells.setAttribute("aria-label", l.state(log.length - 1) in say ? `Newest alert: ${say[l.state(log.length - 1)]}` : "");
  }
}

function frame(t) {
  const ms = Math.min(100, t - last);
  last = t;
  if (running && !document.hidden) {
    for (let left = ms; left > 0; left -= 10) step(Math.min(10, left));
    draw();
  }
  requestAnimationFrame(frame);
}

$("plug").addEventListener("click", () => { if (!running) go(true); turn(!power); });
function go(on) { running = on; $("pause").textContent = on ? "Stop time" : "Let time run"; }
$("pause").addEventListener("click", () => go(!running));
$("again").addEventListener("click", () => { reset(); go(true); });
for (const r of document.querySelectorAll("[name=work]")) r.addEventListener("change", reset);
reset();
if (matchMedia("(prefers-reduced-motion: reduce)").matches) { for (let i = 0; i < 600; i++) step(10); draw(); go(false); }
requestAnimationFrame((t) => { last = t; requestAnimationFrame(frame); });
// For the tests: move time by hand.
window.toy = { step(ms) { for (let i = 0; i < ms; i += 10) step(10); draw(); }, stop: () => go(false), get power() { return power; } };
