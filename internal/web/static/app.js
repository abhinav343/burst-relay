import { hammer, circle, splitPath, galacticPlane } from "./sky.js";

const $ = (id) => document.getElementById(id);
const KINDS = ["burst", "gravitational-wave", "neutrino", "x-ray", "radio", "optical", "gamma-ray", "circular", "other"];
const TYPES = ["initial", "subsequent", "update", "retraction"];

// Everything from an alert goes in as text, never as HTML: anybody on the
// network could have written it.
function el(tag, attrs = {}, ...kids) {
  const svg = ["path", "circle", "g", "text", "ellipse", "title"].includes(tag);
  const e = svg ? document.createElementNS("http://www.w3.org/2000/svg", tag) : document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k.startsWith("on")) e.addEventListener(k.slice(2), v);
    else if (v === true) e.setAttribute(k, "");
    else if (v !== false && v != null) e.setAttribute(k, v);
  }
  e.append(...kids.filter((x) => x != null && x !== false));
  return e;
}

const utc = (t) => new Date(t).toISOString().slice(0, 19).replace("T", " ");
const num = (v, d) => v.toFixed(d).replace("-", "−");
const count = (n, one, many = one + "s") => `${n.toLocaleString("en")} ${n === 1 ? one : many}`;
function ago(ms) {
  const s = Math.max(0, Math.round(ms / 1000));
  if (s < 90) return `${s} s`;
  if (s < 5400) return `${Math.round(s / 60)} min`;
  return s < 172800 ? `${Math.round(s / 3600)} h` : `${Math.round(s / 86400)} days`;
}
function degrees(v) {
  if (v == null) return "";
  if (v < 1 / 60) return `${+(v * 3600).toPrecision(2)} arcsec`;
  return v < 0.1 ? `${+(v * 60).toPrecision(2)} arcmin` : `${+v.toPrecision(2)}°`;
}

async function ask(path, { method = "GET", body, headers } = {}) {
  const r = await fetch(path, { method, headers: { ...(body && { "Content-Type": "application/json" }), ...headers }, body: body && JSON.stringify(body) });
  const text = await r.text();
  if (path.endsWith("/raw") && r.ok) return text;
  let v = null;
  try { v = text ? JSON.parse(text) : null; } catch { /* handled below */ }
  if (!r.ok) throw Object.assign(new Error(v?.error || `The relay answered ${r.status}.`), { status: r.status, said: !!v?.error });
  return v;
}
const api = (path, { token, ...o } = {}) => ask("/v1" + path, { ...o, headers: token && { Authorization: `Bearer ${token}` } });

/* ---------- the line ---------- */

const words = { live: "Live", starting: "Starting", silent: "Silent", off: "Off", lost: "Lost" };
let offset = 0; // their clock minus ours

function sayLine(s) {
  const line = s ? s.gcn.line : "lost";
  document.body.dataset.line = line;
  $("word").textContent = words[line] ?? line;
  const beat = s?.gcn.last_heartbeat;
  const since = beat ? ago(Date.now() + offset - new Date(beat)) : "";
  const from = s?.source === "sim" ? "The stand-in" : "NASA";
  const say = {
    live: `${from} sends a heartbeat every second and it is arriving.`,
    starting: s?.gcn.problem ? `Not connected yet: ${s.gcn.problem}` : "Waiting for the first heartbeat.",
    silent: `The heartbeat stopped ${since} ago, so alerts may be missing. The relay keeps trying. Kafka holds what it could not fetch.`,
    off: "GCN_CLIENT_ID is not set, so no new alerts arrive. Stored ones are below.",
    lost: "This page cannot reach the relay. It keeps trying.",
  }[line];
  if ($("say").textContent !== say) $("say").textContent = say;
  document.title = line === "live" ? "Burst Relay" : `${words[line] ?? line}: Burst Relay`;
  $("practice").hidden = s?.source !== "sim";
  if (!s) return;
  const facts = [["Last heartbeat", beat ? `${since} ago` : "none yet"], ["Alerts stored", s.notices.toLocaleString("en")],
    ["Waiting to be sent", s.deliveries_waiting.toLocaleString("en")], ["Sent on", s.deliveries_done.toLocaleString("en")]];
  if (s.deliveries_dead) facts.push(["Given up", s.deliveries_dead.toLocaleString("en")]);
  if (s.unreadable) facts.push(["Not fully read", s.unreadable.toLocaleString("en")]);
  $("facts").replaceChildren(...facts.map(([k, v]) => el("div", {}, el("dt", {}, k), el("dd", {}, v))));
  $("version").textContent = `Version ${s.version}, running for ${ago(s.up_seconds * 1000)}`;
}

let round = 0;
async function pollStatus() {
  try {
    const s = await api("/status");
    offset = new Date(s.now) - Date.now();
    sayLine(s);
    if (accounts !== s.accounts) openDoor(s.accounts);
    else if (!accounts) refreshSubs().catch(() => {}); // the next round tries again
    else if (++round % 5 === 0) (me ? refreshSubs() : closed ? lookWho() : Promise.resolve()).catch(() => {});
  } catch {
    sayLine(null);
  }
  setTimeout(pollStatus, 2000);
}

/* ---------- alerts ---------- */

let rows = new Map(); // seq -> {n, tr, more}
let older = false; // there may be more in the database
let asked = 0; // number of the last search, so a slow old answer is dropped
const query = () => {
  const f = new FormData($("find"));
  const q = new URLSearchParams({ limit: 200 });
  if (f.get("q").trim()) q.set("q", f.get("q").trim());
  if (f.get("kind")) q.set("kind", f.get("kind"));
  if (f.get("tests")) q.set("tests", "no");
  return q;
};

async function load({ fresh = false, before = 0 } = {}) {
  const mine = fresh ? ++asked : asked;
  const q = query();
  if (before) q.set("before", before);
  let list;
  try {
    list = (await api("/notices?" + q)).notices;
  } catch (e) {
    if (mine === asked && !rows.size) showNone(e.message);
    return;
  }
  if (mine !== asked) return;
  const first = fresh || !rows.size;
  if (fresh) { rows = new Map(); $("rows").replaceChildren(); }
  if (first || before) older = list.length === 200;
  const top = Math.max(0, ...rows.keys());
  for (const n of list) if (!rows.has(n.seq)) rows.set(n.seq, makeRow(n, !first && n.seq > top));
  // Newest first, each row followed by its details if they are open.
  const body = $("rows");
  let at = body.firstChild;
  for (const seq of [...rows.keys()].sort((a, b) => b - a)) {
    for (const tr of [rows.get(seq).tr, rows.get(seq).more]) {
      if (!tr) continue;
      if (tr === at) at = at.nextSibling;
      else body.insertBefore(tr, at);
    }
  }
  $("older").hidden = !older;
  const searching = [...query().keys()].length > 1;
  showNone(rows.size ? "" : searching ? "No stored alert matches this search." : "No alerts yet. New ones appear here by themselves.");
  drawSky();
}

function showNone(text) {
  $("none").textContent = text;
  $("none").hidden = !text;
  $("alerts").querySelector("table").hidden = !!text;
}

function makeRow(n, isNew) {
  const b = el("button", { type: "button", "aria-expanded": "false" }, n.title);
  const tr = el("tr", { class: "row" + (isNew ? " new" : ""), "data-seq": n.seq, onclick: () => toggle(n.seq) },
    el("td", {}, utc(n.received_at)),
    el("td", {}, b, n.test && el("span", { class: "flag" }, "test"), n.not_a_burst && el("span", { class: "flag" }, "not a burst"), n.parse_error && el("span", { class: "flag" }, "not fully read")),
    el("td", { class: "type " + n.alert_type }, n.alert_type),
    el("td", {}, n.ra != null ? `${num(n.ra, 2)}, ${n.dec < 0 ? "" : "+"}${num(n.dec, 2)}` : n.has_skymap || n.kind === "gravitational-wave" && n.alert_type !== "retraction" ? "sky map" : ""),
    el("td", {}, degrees(n.error_deg)));
  return { n, tr, more: null };
}

async function toggle(seq, open) {
  const r = rows.get(seq);
  if (!r) return;
  const show = open ?? !r.more;
  r.tr.querySelector("button").setAttribute("aria-expanded", show);
  if (!show) { r.more?.remove(); r.more = null; return; }
  if (r.more) return;
  const cell = el("td", { colspan: 5 });
  r.more = el("tr", { class: "more" }, cell);
  r.tr.after(r.more);
  const n = r.n;
  const facts = [["Mission", [n.mission, n.instrument].filter(Boolean).join(", ")], ["Kind", n.kind], ["Event time", n.trigger_time && utc(n.trigger_time) + " UTC"],
    ["Sent", n.published_at && utc(n.published_at) + " UTC"],
    ["Error", n.error_deg != null && degrees(n.error_deg) + (n.containment ? ` (${Math.round(n.containment * 100)}% sure)` : "")],
    ["False alarms", n.far_hz && farWords(n.far_hz)], ["Topic", n.topic], ["Number", n.seq], ["Not read", n.parse_error]].filter(([, v]) => v);
  if (/^https?:\/\//.test(n.skymap_url ?? "")) facts.push(["Sky map", el("a", { href: n.skymap_url, rel: "noopener noreferrer" }, n.skymap_url)]);
  facts.push(["At NASA", el("a", { href: atNASA(n), rel: "noopener noreferrer" }, n.kind === "circular" ? "the circulars about this" : "what these notices are")]);
  const story = el("div");
  const raw = el("div", {}, el("button", { type: "button", id: `raw-${seq}`, class: "raw", onclick: async (e) => {
    e.target.disabled = true;
    try { raw.replaceChildren(el("h3", {}, "As it was sent"), el("pre", { tabindex: 0 }, await api(`/notices/${seq}/raw`))); }
    catch (x) {
      if (x.status === 410) return raw.replaceChildren(el("p", {}, `${x.message[0].toUpperCase()}${x.message.slice(1)}.`)); // gone for good
      e.target.disabled = false; e.target.textContent = `${x.message} Try again`;
    }
  } }, `Show it as it was sent (${count(n.size, "byte")})`));
  cell.append(el("div", { class: "cols" }, el("div", {}, el("h3", {}, "This alert"), el("dl", {}, ...facts.flatMap(([k, v]) => [el("dt", {}, k), el("dd", {}, v)]))), story), raw);
  if (!n.event_key) return;
  try {
    const all = (await api("/notices?" + new URLSearchParams({ event: n.event_key, after: 0, limit: 100 }))).notices;
    const zero = new Date(all.find((x) => x.trigger_time)?.trigger_time ?? all[0].received_at);
    story.append(el("h3", {}, `The whole event, ${count(all.length, "alert")}`), el("ol", { class: "story" }, ...all.map((x) => {
      const late = new Date(x.alert_time ?? x.published_at ?? x.received_at) - zero;
      return el("li", { class: x.seq === seq ? "here" : "" }, el("span", {}, late >= 0 ? `after ${ago(late)}` : utc(x.received_at).slice(11)),
        el("span", {}, x.alert_type + (x.error_deg != null ? `, within ${degrees(x.error_deg)}` : "") + (x.kind === "circular" ? `: ${x.title}` : "")));
    })));
  } catch (e) { story.append(el("p", {}, e.message)); }
}

// NASA asks everyone who shows its alerts to link back. Single notices have no
// page of their own there, circulars do.
function atNASA(n) {
  return n.kind === "circular" ? "https://gcn.nasa.gov/circulars?" + new URLSearchParams({ query: n.event_name || n.title }) : "https://gcn.nasa.gov/notices";
}

function farWords(hz) {
  const year = hz * 31557600;
  return year >= 1 ? `about ${count(+year.toPrecision(2), "a year", "a year")}` : `about one in ${count(+(1 / year).toPrecision(2), "year")}`;
}

function wait(f, ms) { let t; return () => { clearTimeout(t); t = setTimeout(f, ms); }; }

function listen() {
  const s = new EventSource("/v1/live");
  let due = null;
  // At most one look every half second, however many alerts arrive.
  const soon = () => { due ??= setTimeout(() => { due = null; load(); }, 500); };
  s.addEventListener("notice", soon);
  s.addEventListener("open", soon); // whatever came while we were away
  s.addEventListener("error", () => { if (s.readyState === EventSource.CLOSED) setTimeout(listen, 3000); });
}

/* ---------- the sky ---------- */

const S = 100; // px per unit of the projection
const pathOf = (pts) => splitPath(pts).map((l) => "M" + l.map(([x, y]) => `${(x * S).toFixed(1)} ${(-y * S).toFixed(1)}`).join("L")).join("");
let chosen = null;

function drawGrid() {
  const g = el("g", { "aria-hidden": "true" }, el("ellipse", { class: "oval", rx: 2 * Math.SQRT2 * S, ry: Math.SQRT2 * S }));
  let d = "";
  for (let dec = -60; dec <= 60; dec += 30) d += pathOf(Array.from({ length: 121 }, (_, i) => [180 - .001 - i * 2.99998, dec]).map(([ra, de]) => hammer(ra, de)));
  for (let ra = -150; ra <= 150; ra += 30) d += pathOf(Array.from({ length: 61 }, (_, i) => hammer(ra, -90 + i * 3)));
  g.append(el("path", { class: "grid", d }), el("path", { class: "plane", d: pathOf(galacticPlane().map(([r, de]) => hammer(r, de))) }));
  for (const ra of [60, 120, 240, 300]) { const [x, y] = hammer(ra, 0); g.append(el("text", { x: x * S + 2, y: -y * S - 2 }, `${ra}°`)); }
  for (const dec of [-60, -30, 30, 60]) { const [x, y] = hammer(0, dec); g.append(el("text", { x: x * S + 2, y: -y * S - 2 }, `${dec < 0 ? "−" : "+"}${Math.abs(dec)}°`)); }
  $("map").append(g, el("g", { id: "rings" }), el("g", { id: "events" }));
}

function drawSky() {
  const events = new Map(); // newest position wins
  const back = new Set();
  for (const seq of [...rows.keys()].sort((a, b) => b - a)) {
    const { n } = rows.get(seq);
    const key = n.event_key || `#${n.seq}`;
    if (n.alert_type === "retraction") back.add(key);
    if (n.ra != null && n.dec != null && !events.has(key)) events.set(key, n);
  }
  const list = [...events].reverse();
  $("events").replaceChildren(...list.map(([key, n]) => {
    const [x, y] = hammer(n.ra, n.dec).map((v, i) => (i ? -v : v) * S);
    const label = n.title + (back.has(key) ? ", taken back" : "");
    const pick = () => { chosen = key; drawSky(); toggle(n.seq, true); rows.get(n.seq).tr.scrollIntoView({ block: "center" }); rows.get(n.seq).tr.querySelector("button").focus({ preventScroll: true }); };
    const over = () => { rings(n); tip(label, x, y); };
    const out = () => { rings(); $("tip").hidden = true; };
    return el("g", { class: "ev" + (key === chosen ? " on" : ""), tabindex: 0, role: "button", "aria-label": label, transform: `translate(${x.toFixed(1)} ${y.toFixed(1)})`,
      onclick: pick, onkeydown: (e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); pick(); } },
      onpointerenter: over, onpointerleave: out, onfocus: over, onblur: out },
      el("circle", { class: "hit", r: 9 }), back.has(key) ? el("path", { d: "M-4 -4L4 4M-4 4L4 -4" }) : el("circle", { class: "dot", r: 3.6 }));
  }));
  const newest = list.filter(([k]) => !back.has(k)).slice(-6).map(([, n]) => n);
  rings.base = newest;
  rings();
  const without = new Set([...rows.values()].map(({ n }) => n.event_key || `#${n.seq}`)).size - events.size;
  $("sky-say").textContent = rows.size ? `${count(events.size, "event")} from the list below with a position${without ? `, and ${without.toLocaleString("en")} without one` : ""}. The error circles of the six newest are drawn; point at any other to see its own.` : "Positions appear here as alerts arrive.";
}

function rings(one) {
  const list = one ? [one] : rings.base ?? [];
  $("rings").replaceChildren(...list.filter((n) => n.error_deg > .5).map((n) => el("path", { class: "ring", d: pathOf(circle(n.ra, n.dec, Math.min(n.error_deg, 179)).map(([r, d]) => hammer(r, d))) })));
}

function tip(text, x, y) {
  const t = $("tip"), box = $("map").getBoundingClientRect(), k = box.width / 596;
  t.textContent = text;
  t.hidden = false;
  const half = t.offsetWidth / 2;
  t.style.left = `${Math.min(Math.max((x + 298) * k, half), box.width - half)}px`;
  t.style.top = `${(y + 154) * k}px`;
}

/* ---------- receivers ---------- */

// There are two ways in. On a relay of your own you type its token. On one
// with accounts you sign in with GitHub, and the page gets a pass that is good
// for ten minutes. The pass stays in memory, so it is gone with the page.
let accounts = null; // which of the two; null until the relay has said so
let token = "";
let until = 0; // when the pass runs out
let me = null; // who is signed in
let closed = false; // accounts does not answer
let editing = null;

async function call(path, o = {}) {
  if (!accounts) {
    try { return await api(path, { ...o, token }); }
    catch (e) { if (e.status === 401) lock("That token is not right."); throw e; }
  }
  const fresh = Date.now() > until;
  if (fresh) await newPass();
  try { return await api(path, { ...o, token }); }
  catch (e) {
    if (e.status !== 401 || fresh) throw e;
    await newPass(); // this computer may have slept, or its clock may be wrong
    return api(path, { ...o, token });
  }
}

let asking = null; // two calls at once share one new pass
const newPass = () => asking ??= account("/token", { method: "POST" })
  .then((p) => { token = p.token; until = Date.now() + (p.expires_in - 60) * 1000; })
  .finally(() => { asking = null; });

async function account(path, o = {}) {
  const proof = document.cookie.match(/(?:^|; )XSRF-TOKEN=([^;]+)/)?.[1]; // another site could not read this
  try { return await ask("/account" + path, { ...o, headers: proof && { "X-XSRF-TOKEN": proof } }); }
  catch (e) {
    if (e.status === 401 && me) signedOut("You were signed out. Sign in again to go on.");
    if (!e.status || (e.status >= 500 && !e.said)) throw Object.assign(new Error("Signing in does not work right now. Alerts still go out."), { closed: true });
    throw e;
  }
}

function openDoor(withAccounts) {
  accounts = withAccounts;
  lock();
  if (!accounts) {
    token = sessionStorage.getItem("burst-token") ?? "";
    if (token) unlock().catch((e) => { if (e.status !== 401) $("token-wrong").textContent = e.message; });
    return;
  }
  const failed = new URLSearchParams(location.search).get("signin") === "failed";
  if (failed) window.history.replaceState(null, "", location.pathname + location.hash);
  // GitHub sends people back to this part of the page, and the alerts above
  // it may push it away while they load.
  Promise.all([first, lookWho(failed ? "Signing in did not work. You can try it again." : "")]).then(() => { if (location.hash === "#send") $("send").scrollIntoView(); });
}

// Asks accounts who is signed in, if anybody is.
async function lookWho(why = "") {
  try {
    me = await account("/me");
    closed = false;
    await unlock();
    showMe();
  } catch (e) {
    if (e.status === 401) signedOut(why);
    else signedOut(e.message, true); // and ask again in a while
  }
}

function signedOut(why = "", isClosed = false) {
  me = null;
  closed = isClosed;
  lock();
  $("sign-in-say").textContent = why;
  $("github").hidden = closed;
}

// Shows the door, with nothing of what was behind it.
function lock(why = "") {
  token = "";
  until = 0;
  $("manage").hidden = true;
  $("sign-in").hidden = !accounts;
  $("token-form").hidden = !!accounts;
  $("token-wrong").textContent = why;
  if (accounts === false && why) sessionStorage.removeItem("burst-token");
  form.hidden = true;
  for (const id of ["subs", "secret", "keys"]) $(id).replaceChildren();
}

async function unlock() {
  const l = (await call("/subscriptions")).subscriptions;
  $("sign-in").hidden = $("token-form").hidden = true;
  $("manage").hidden = false;
  $("lock").textContent = accounts ? "Sign out" : "Forget the token";
  $("who").textContent = accounts ? `Signed in as ${me.name}.` : "";
  $("mine").hidden = !accounts;
  showSubs(l);
}

function showMe() {
  $("my-name").textContent = me.name;
  $("keys").replaceChildren(...me.keys.map((k) => el("li", {}, el("b", {}, k.name), el("code", {}, k.starts + "…"),
    el("span", {}, `Made ${utc(k.created_at).slice(0, 10)}, ${k.last_used_at ? `last used ${utc(k.last_used_at).slice(0, 10)}` : "never used"}`),
    sure("Delete", () => mine(async () => { await account(`/keys/${k.id}`, { method: "DELETE" }); await refreshMe(); })))));
}
const refreshMe = async () => { me = await account("/me"); showMe(); };

async function mine(f) {
  $("mine-wrong").textContent = "";
  try { await f(); } catch (e) { $("mine-wrong").textContent = e.message; }
}

// A button that has to be pressed twice.
function sure(label, f, cls = "quiet") {
  return el("button", { type: "button", class: cls, onclick: async (e) => {
    const b = e.currentTarget;
    if (!b.dataset.sure) {
      b.dataset.sure = "1"; b.textContent = `Really ${label.toLowerCase()}?`;
      setTimeout(() => { delete b.dataset.sure; b.textContent = label; }, 5000);
      return;
    }
    b.disabled = true;
    await f();
    b.disabled = false;
  } }, label);
}

const reload = async () => showSubs((await call("/subscriptions")).subscriptions);

function filterWords(f) {
  const w = [];
  if (f.kinds) w.push(f.kinds.join(" or "));
  if (f.missions) w.push("from " + f.missions.join(" or "));
  if (f.alert_types) w.push(f.alert_types.join(" or ") + " only");
  if (f.max_error_deg != null) w.push(`error within ${degrees(f.max_error_deg)}`);
  if (f.max_far_hz != null) w.push(`false alarms ${farWords(f.max_far_hz)} at most`);
  if (f.max_age_seconds != null) w.push(`not older than ${ago(f.max_age_seconds * 1000)}`);
  if (f.near) w.push(`within ${f.near.radius_deg}° of ${f.near.ra}, ${f.near.dec}`);
  if (f.visible) w.push(`above ${f.visible.min_alt_deg}° at ${f.visible.lat}, ${f.visible.lon} with the Sun below ${f.visible.max_sun_deg}°${f.visible.within_hours ? ` within ${f.visible.within_hours} h` : " now"}`);
  if (f.include_tests) w.push("tests too");
  return w.length ? w.join("; ") : "every alert that is not a test";
}

function showSubs(list) {
  const none = accounts ? "You have no receivers yet." : "No receivers yet. Alerts are stored, and sent to nobody.";
  $("subs").replaceChildren(...(list.length ? list.map((s) => Object.assign(subView(s), { shows: shows(s) })) : [el("p", {}, none)]));
}

const countWords = (s) => `${s.sent.toLocaleString("en")} sent, ${s.waiting.toLocaleString("en")} waiting, ${s.dead.toLocaleString("en")} given up`;
const shows = (s) => `${s.active} ${!!s.confirmed_at}`; // what decides which buttons there are
const stateWords = (s) => !s.confirmed_at ? "Waiting for the check. Nothing is sent until your receiver has answered it." : s.active ? s.failing_since ? `Failing since ${utc(s.failing_since)} UTC. The relay keeps trying.` : "" : s.paused_reason ? `Paused: ${s.paused_reason}` : "Paused.";

// Bring the numbers up to date and leave whatever is open as it is. If the
// relay paused a receiver itself, the buttons have to change too.
async function refreshSubs() {
  if ($("manage").hidden) return;
  const list = (await call("/subscriptions")).subscriptions;
  const views = new Map([...$("subs").querySelectorAll(".sub")].map((v) => [v.dataset.id, v]));
  if (list.length !== views.size || list.some((s) => !views.has(s.id) || views.get(s.id).shows !== shows(s))) return showSubs(list);
  for (const s of list) {
    views.get(s.id).querySelector(".counts").textContent = countWords(s);
    views.get(s.id).querySelector(".state").textContent = stateWords(s);
  }
}

function subView(s) {
  const note = el("p", { class: "note", role: "status" });
  const under = el("div", { class: "scroll" });
  const act = (label, f, cls = "quiet") => el("button", { type: "button", class: cls, onclick: async (e) => {
    const b = e.currentTarget;
    b.disabled = true;
    try { await f(b); } catch (x) { note.textContent = x.message; }
    b.disabled = false;
  } }, label);
  const path = `/subscriptions/${encodeURIComponent(s.id)}`;
  const really = (label, f) => sure(label, async () => { try { await f(); } catch (x) { note.textContent = x.message; } });
  const check = async () => {
    const r = await call(path + "/confirm", { method: "POST" });
    if (!r.ok) { note.textContent = `It did not work: ${r.error}`; return; }
    await reload();
    $("subs").querySelector(`[data-id="${s.id}"] .note`).textContent = "It answered. Alerts go there from now on.";
  };
  return el("article", { class: "sub", "data-id": s.id }, el("h3", {}, s.name), el("p", { class: "where" }, s.url), el("p", {}, `Gets ${filterWords(s.filter)}.`),
    el("p", { class: "counts" }, countWords(s)), el("p", { class: "state" }, stateWords(s)),
    el("div", { class: "bar" },
      !s.confirmed_at && act("Check it", check, ""),
      s.confirmed_at && act("Send a test", async () => { const r = await call(path + "/test", { method: "POST" }); note.textContent = r.ok ? `It answered ${r.status} in ${r.took_ms} ms.` : `It did not work: ${r.error}`; }, ""),
      s.confirmed_at && act("History", () => history(s, under), ""),
      act("Change", () => openForm(s)),
      s.confirmed_at && act(s.active ? "Pause" : "Resume", async () => { await call(path, { method: "PATCH", body: { active: !s.active } }); await reload(); }),
      really("New secret", async () => { showSecret(s.name, (await call(path + "/secret", { method: "POST" })).secret); }),
      really("Delete", async () => { await call(path, { method: "DELETE" }); await reload(); })),
    note, under);
}

async function history(s, into) {
  if (into.childElementCount) return into.replaceChildren();
  const l = (await call(`/subscriptions/${encodeURIComponent(s.id)}/deliveries`)).deliveries;
  if (!l.length) return into.replaceChildren(el("p", {}, "Nothing has been sent yet."));
  const row = (d) => {
    const again = d.state !== "pending" && el("button", { type: "button", class: "quiet", onclick: async (e) => { e.target.disabled = true; await call(`/deliveries/${d.id}/again`, { method: "POST" }); e.target.textContent = "Queued"; } }, "Send again");
    const what = d.state === "done" ? "sent" : d.state === "dead" ? "given up" : d.attempts && d.next_at ? `next try ${utc(d.next_at).slice(11)}` : "waiting";
    return el("tr", {}, el("td", {}, utc(d.created_at)), el("td", {}, d.title), el("td", {}, d.alert_type), el("td", {}, what), el("td", {}, count(d.attempts, "try", "tries")),
      el("td", {}, d.last_error || (d.last_status ? `answered ${d.last_status}` : "")), el("td", {}, again || ""));
  };
  into.replaceChildren(el("table", {}, el("thead", {}, el("tr", {}, ...["Queued, UTC", "Alert", "Type", "State", "Tries", "Last answer", ""].map((t) => el("th", { scope: "col" }, t)))), el("tbody", {}, ...l.map(row))));
}

const example = (file) => `https://github.com/abhinav343/burst-relay/blob/main/examples/${file}`;
const showSecret = (name, secret) => showOnce(`Secret for ${name}`, secret, "The receiver uses this to check that a call really came from the relay. It is shown only now.",
  accounts && el("p", {}, "Give it to your receiver, and then press “Check it” below. The relay asks your receiver whether it wants alerts. These two know how to answer: ",
    el("a", { href: example("receiver.py") }, "one in Python"), " and ", el("a", { href: example("receiver/main.go") }, "one in Go"), "."));

function showOnce(title, secret, why, more) {
  const copy = el("button", { type: "button", onclick: async () => { try { await navigator.clipboard.writeText(secret); copy.textContent = "Copied"; } catch { copy.textContent = "Select it and copy by hand"; } } }, "Copy");
  $("secret").replaceChildren(el("div", { class: "secret" }, el("h3", {}, title), el("p", {}, why), el("code", {}, secret), more,
    el("div", { class: "bar" }, copy, el("button", { type: "button", class: "quiet", onclick: () => $("secret").replaceChildren() }, "I have it"))));
  $("secret").scrollIntoView({ block: "center" });
}

const form = $("sub-form");
const tick = (group, v) => el("label", { class: "tick" }, el("input", { type: "checkbox", name: group, value: v }), v);
$("f-kinds").append(...KINDS.map((k) => tick("kinds", k)));
$("f-types").append(...TYPES.map((k) => tick("alert_types", k)));
$("find").elements.kind.append(...KINDS.map((k) => el("option", { value: k }, k)));

function openForm(s) {
  editing = s ?? null;
  form.reset();
  $("sub-wrong").textContent = "";
  $("tried").replaceChildren();
  $("sub-form-h").textContent = s ? `Change ${s.name}` : "Add a receiver";
  if (s) {
    const f = s.filter, e = form.elements;
    e.name.value = s.name; e.url.value = s.url;
    for (const b of form.querySelectorAll("[name=kinds],[name=alert_types]")) b.checked = f[b.name]?.includes(b.value) ?? false;
    e.missions.value = f.missions?.join(", ") ?? "";
    e.max_error_deg.value = f.max_error_deg ?? ""; e.max_age_seconds.value = f.max_age_seconds ?? "";
    e.far_year.value = f.max_far_hz != null ? +(f.max_far_hz * 31557600).toPrecision(12) : "";
    e.include_tests.checked = !!f.include_tests;
    for (const g of ["near", "visible"]) for (const [k, v] of Object.entries(f[g] ?? {})) e[`${g}_${k}`].value = v;
  }
  form.hidden = false;
  form.scrollIntoView({ block: "start" });
  form.elements.name.focus({ preventScroll: true });
}

function readForm() {
  const d = new FormData(form), f = {};
  const label = (n) => form.elements[n].closest("label").firstChild.textContent.trim();
  const number = (n, need) => {
    const t = d.get(n).trim().replace("−", "-");
    if (!t) { if (need) throw new Error(`Fill in "${label(n)}" too, or empty that whole part.`); return undefined; }
    if (!Number.isFinite(+t)) throw new Error(`"${label(n)}" must be a number.`);
    return +t;
  };
  const set = (k, v) => { if (v !== undefined) f[k] = v; };
  if (d.getAll("kinds").length) f.kinds = d.getAll("kinds");
  if (d.getAll("alert_types").length) f.alert_types = d.getAll("alert_types");
  const m = d.get("missions").split(",").map((x) => x.trim()).filter(Boolean);
  if (m.length) f.missions = m;
  set("max_error_deg", number("max_error_deg"));
  set("max_age_seconds", number("max_age_seconds"));
  const far = number("far_year");
  if (far !== undefined) f.max_far_hz = far / 31557600;
  if (d.get("include_tests")) f.include_tests = true;
  const any = (l) => l.some((n) => d.get(n).trim());
  const near = ["near_ra", "near_dec", "near_radius_deg"], vis = ["visible_lat", "visible_lon", "visible_min_alt_deg", "visible_max_sun_deg", "visible_within_hours"];
  if (any(near)) f.near = { ra: number(near[0], true), dec: number(near[1], true), radius_deg: number(near[2], true) };
  if (any(vis)) f.visible = { lat: number(vis[0], true), lon: number(vis[1], true), min_alt_deg: number(vis[2]) ?? 30, max_sun_deg: number(vis[3]) ?? -12, within_hours: number(vis[4]) ?? 0 };
  return { name: d.get("name").trim(), url: d.get("url").trim(), filter: f };
}

async function guarded(f) {
  $("sub-wrong").textContent = "";
  try { await f(); } catch (e) { $("sub-wrong").textContent = e.message; }
}

form.addEventListener("submit", (e) => {
  e.preventDefault();
  guarded(async () => {
    const v = readForm();
    if (!v.name || !v.url) throw new Error("A name and an address are needed.");
    if (editing) await call(`/subscriptions/${encodeURIComponent(editing.id)}`, { method: "PATCH", body: v });
    else showSecret(v.name, (await call("/subscriptions", { method: "POST", body: v })).secret);
    form.hidden = true;
    await reload();
  });
});
$("try").addEventListener("click", () => guarded(async () => {
  const r = await api("/filters/check", { method: "POST", body: readForm().filter });
  $("tried").replaceChildren(el("h3", {}, `${r.wanted.toLocaleString("en")} of the last ${count(r.looked_at, "alert")} would have been sent`),
    el("div", { class: "scroll" }, el("table", {}, el("tbody", {}, ...r.notices.slice(0, 25).map((n) => el("tr", {}, el("td", {}, n.wanted ? "sent" : "left out"), el("td", {}, n.title), el("td", {}, n.followed ? "follows one that was sent" : n.why ?? "")))))),
    r.notices.length > 25 ? el("p", {}, "The newest 25 are shown.") : "");
}));
$("cancel").addEventListener("click", () => { form.hidden = true; });
$("new-sub").addEventListener("click", () => openForm());
$("lock").addEventListener("click", async () => {
  if (!accounts) { sessionStorage.removeItem("burst-token"); return lock(); }
  try { await account("/sign-out", { method: "POST" }); signedOut(); } catch (e) { if (me) $("who").textContent = e.message; }
});
$("key-form").addEventListener("submit", (e) => {
  e.preventDefault();
  mine(async () => {
    const k = await account("/keys", { method: "POST", body: { name: new FormData(e.target).get("key_name") } });
    e.target.reset();
    showOnce(`API key for ${k.name}`, k.key, "It is shown only now.", el("p", {}, "To use it with burstctl, set BURST_URL to ", el("code", { class: "in" }, location.origin), " and BURST_KEY to this key."));
    await refreshMe();
  });
});
$("delete-form").addEventListener("submit", (e) => {
  e.preventDefault();
  mine(async () => {
    if (new FormData(e.target).get("user_name").trim() !== me.name) throw new Error("That is not your user name, so nothing was deleted.");
    await account("", { method: "DELETE" });
    e.target.reset();
    signedOut("Your account is deleted.");
  });
});
$("token-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  $("token-wrong").textContent = "";
  token = new FormData(e.target).get("token").trim();
  e.target.reset();
  try { await unlock(); sessionStorage.setItem("burst-token", token); } catch (x) { $("token-wrong").textContent = x.message; }
});

/* ---------- start ---------- */

$("find").addEventListener("submit", (e) => e.preventDefault());
$("find").addEventListener("input", wait(() => load({ fresh: true }), 250));
$("older").addEventListener("click", async (e) => { e.target.disabled = true; await load({ before: Math.min(...rows.keys()) }); e.target.disabled = false; });
drawGrid();
const first = load().catch(() => {});
pollStatus();
listen();
