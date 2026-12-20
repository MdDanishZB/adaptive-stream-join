"use strict";
const $ = id => document.getElementById(id);
const SHOWN = 150;                    // ticks visible in the time charts
const SERIES = [["baseline", "Baseline", "b"], ["adaptive", "Adaptive", "a"]];
let ticks = [], status = null, queued = false;

// ---------- formatting ----------
const int = n => Math.round(n).toLocaleString("en-US");
const compact = n => n >= 1e6 ? +(n / 1e6).toFixed(1) + "M" : n >= 1e4 ? Math.round(n / 1e3) + "K" : int(n);
const ms = n => int(n) + " ms";
const sec = n => n < 1000 ? Math.round(n) + " ms" : (n / 1000).toFixed(1) + " s";
const times = n => n.toFixed(1) + "×";
// Never round a result with missing matches up to 100%.
const pct = n => (n >= 1 ? "100" : Math.min(n * 100, 99.9).toFixed(1)) + "%";
const esc = s => String(s).replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));

// ---------- derived values ----------
const at = t => t.tick * status.tickSeconds + " s";   // event time at the end of a batch
const busiest = w => { const sum = w.reduce((a, b) => a + b, 0); return sum ? Math.max(...w) * w.length / sum : 1; };
function found(i, name) {
  let got = 0, all = 0;
  for (let j = Math.max(0, i - 9); j <= i; j++) { got += ticks[j][name].matches; all += ticks[j].truth; }
  return all ? got / all : 1;
}

// ---------- charts ----------
function niceMax(v) {
  const p = 10 ** Math.floor(Math.log10(v || 1));
  return [1, 2, 4, 6, 8, 10].map(m => m * p).find(m => m >= v);
}

function lineChart(el, { value, fmt, axis = fmt, min = 0, max, ref }) {
  const W = el.clientWidth, H = el.clientHeight, L = 46, R = 62, T = 14, B = 22;
  if (!W) return;
  const from = Math.max(0, ticks.length - SHOWN), view = ticks.slice(from);
  const data = SERIES.map(([name]) => view.map((_, i) => value(from + i, name)));
  const top = max ?? niceMax(Math.max(ref ? ref.at : 0, ...data.flat()) * 1.02);
  const bottom = typeof min === "function" ? min(Math.min(...data.flat())) : min;
  const x = i => L + (W - L - R) * i / Math.max(1, Math.max(view.length - 1, 30));
  const y = v => T + (H - T - B) * (1 - (v - bottom) / (top - bottom));
  let s = "";
  for (let i = 0; i <= 4; i++) {
    const v = bottom + (top - bottom) * i / 4;
    s += `<line x1="${L}" x2="${W - R}" y1="${y(v)}" y2="${y(v)}" stroke="var(--${i ? "grid" : "axis"})"/><text x="${L - 8}" y="${y(v) + 4}" text-anchor="end">${axis(v)}</text>`;
  }
  // Number the guided steps where they begin, in full if there is room.
  const wide = i => { let j = i; while (j < view.length - 1 && view[j + 1].step === view[i].step) j++; return j === view.length - 1 || x(j) - x(i) > 46; };
  view.forEach((t, i) => {
    if (i && t.step !== view[i - 1].step) s += `<line x1="${x(i)}" x2="${x(i)}" y1="${T}" y2="${H - B}" stroke="var(--axis)"/>`;
    if (t.step && (!i || t.step !== view[i - 1].step)) s += `<text x="${x(i) + 4}" y="${T - 3}">${wide(i) ? "Step " : ""}${stepNumber(t.step)}</text>`;
  });
  if (ref) s += `<line x1="${L}" x2="${W - R}" y1="${y(ref.at)}" y2="${y(ref.at)}" stroke="var(--ink-2)" stroke-width="1.5" stroke-dasharray="6 4"/><text x="${L + 6}" y="${y(ref.at) - 5}">${ref.label}</text>`;
  data.forEach((d, k) => {
    const c = SERIES[k][2];
    s += `<polyline fill="none" stroke="var(--${c})" stroke-width="2" stroke-linejoin="round" stroke-linecap="round" points="${d.map((v, i) => `${x(i)},${y(Math.max(v, bottom))}`).join(" ")}"/>`;
  });
  // End labels; nudged apart only when they would overlap.
  const ends = data.map((d, k) => ({ k, v: d.at(-1), y: y(Math.max(d.at(-1), bottom)) })).sort((p, q) => p.y - q.y);
  let ly = ends.map(e => e.y);
  if (ly[1] - ly[0] < 15) { const m = Math.min(Math.max((ly[0] + ly[1]) / 2, T + 8), H - B - 8); ly = [m - 7.5, m + 7.5]; }
  ends.forEach((e, i) => s += `<circle cx="${x(view.length - 1)}" cy="${e.y}" r="4" fill="var(--${SERIES[e.k][2]})" stroke="var(--surface)" stroke-width="2"/><text class="end" x="${x(view.length - 1) + 9}" y="${ly[i] + 4}">${fmt(e.v)}</text>`);
  s += `<text x="${L}" y="${H - 5}">${at(view[0])}</text>`;
  if (view.length > 8) s += `<text x="${x(view.length - 1)}" y="${H - 5}" text-anchor="end">${at(view.at(-1))}</text>`;
  s += `<line class="cross" y1="${T}" y2="${H - B}" stroke="var(--ink-2)" visibility="hidden"/>`;
  el.innerHTML = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(el.previousElementSibling.textContent)}. Latest: ${data.map((d, k) => SERIES[k][1] + " " + fmt(d.at(-1))).join(", ")}">${s}</svg>`;
  el.hover = (mx) => {
    const i = Math.min(view.length - 1, Math.max(0, Math.round((mx - L) / (x(1) - x(0)))));
    const line = el.querySelector(".cross");
    line.setAttribute("x1", x(i)); line.setAttribute("x2", x(i)); line.setAttribute("visibility", "visible");
    const title = `${at(view[i])}${view[i].step ? " · " + esc(view[i].step) : ""}`;
    return tipRows(title, SERIES.map(([, n, c], k) => [n, c, fmt(data[k][i])]).concat(ref ? [[ref.name, null, fmt(ref.at)]] : []));
  };
  rehover(el);
}

function barChart(el) {
  const W = el.clientWidth, H = el.clientHeight, L = 46, R = 8, T = 14, B = 22;
  if (!W) return;
  const t = ticks.at(-1), data = SERIES.map(([name]) => t[name].work), n = data[0].length;
  const top = niceMax(Math.max(...data.flat()) * 1.05), slot = (W - L - R) / n, bar = Math.min(24, slot * .36);
  const y = v => T + (H - T - B) * (1 - v / top);
  let s = "";
  for (let i = 0; i <= 4; i++) s += `<line x1="${L}" x2="${W - R}" y1="${y(top * i / 4)}" y2="${y(top * i / 4)}" stroke="var(--${i ? "grid" : "axis"})"/><text x="${L - 8}" y="${y(top * i / 4) + 4}" text-anchor="end">${compact(top * i / 4)}</text>`;
  for (let p = 0; p < n; p++) {
    const mid = L + slot * (p + .5);
    SERIES.forEach(([, , c], k) => {
      const h = y(0) - y(data[k][p]), r = Math.min(4, h), x0 = mid + (k ? 1 : -1 - bar);
      s += `<path fill="var(--${c})" d="M${x0} ${y(0)}v${-(h - r)}q0 ${-r} ${r} ${-r}h${bar - 2 * r}q${r} 0 ${r} ${r}v${h - r}z"/>`;
    });
    s += `<text x="${mid}" y="${H - 5}" text-anchor="middle">${p + 1}</text>`;
  }
  el.innerHTML = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Work per partition. Busiest against average: ${SERIES.map(([name, l]) => l + " " + times(busiest(t[name].work))).join(", ")}">${s}</svg>`;
  el.hover = mx => {
    const p = Math.min(n - 1, Math.max(0, Math.floor((mx - L) / slot)));
    return tipRows(`Partition ${p + 1}`, SERIES.map(([, l, c], k) => [l, c, int(data[k][p])]));
  };
  rehover(el);
}

// ---------- tooltip ----------
let pointer = null;
const tipRows = (title, rows) => `<strong>${title}</strong>` + rows.map(([n, c, v]) => `<div>${c ? `<i class="key ${c}"></i>` : ""}<span>${n}</span><b>${v}</b></div>`).join("");
function showTip(el) {
  const box = el.getBoundingClientRect(), tip = $("tip");
  tip.innerHTML = el.hover(pointer.x - box.left);
  tip.hidden = false;
  const left = pointer.x + 16 + tip.offsetWidth > innerWidth ? pointer.x - 16 - tip.offsetWidth : pointer.x + 16;
  tip.style.left = left + "px";
  tip.style.top = Math.min(pointer.y + 12, innerHeight - tip.offsetHeight - 8) + "px";
}
const rehover = el => { if (pointer && pointer.el === el) showTip(el); };
document.querySelectorAll(".chart").forEach(el => {
  el.addEventListener("pointermove", e => { pointer = { el, x: e.clientX, y: e.clientY }; if (el.hover) showTip(el); });
  el.addEventListener("pointerleave", () => { pointer = null; $("tip").hidden = true; const c = el.querySelector(".cross"); if (c) c.setAttribute("visibility", "hidden"); });
});

// ---------- rendering ----------
// The guide always starts on a cleared board, so steps are numbered in order of appearance.
const stepNumber = name => [...new Set(ticks.map(t => t.step).filter(Boolean))].indexOf(name) + 1;

function tile(title, b, a, note) {
  return `<div class="tile"><h3>${title}</h3><div><i class="key b"></i>${b}</div><div><i class="key a"></i>${a}</div><p>${note}</p></div>`;
}

function render() {
  queued = false;
  const ready = ticks.length > 0;
  $("board").hidden = !ready;
  $("waiting").hidden = ready;
  if (!ready) return;
  const i = ticks.length - 1, t = ticks[i], b = t.baseline, a = t.adaptive;
  const recent = ticks.slice(-5), avg = n => recent.reduce((s, x) => s + x[n].ms, 0) / recent.length;
  const [bm, am] = [avg("baseline"), avg("adaptive")];
  const ratio = (hi, lo, word) => hi / lo < 1.05 ? "About the same" : `${times(hi / lo)} ${word}`;
  const held = 1 - a.stateRows / b.stateRows;
  const [bf, af] = [found(i, "baseline"), found(i, "adaptive")];
  $("tiles").innerHTML =
    tile("Batch time, last 5", ms(bm), ms(am), bm >= am ? ratio(bm, am, "faster") : ratio(am, bm, "slower")) +
    tile("Tuples held in memory", compact(b.stateRows), compact(a.stateRows), Math.abs(held) < .03 ? "About the same" : `${Math.round(Math.abs(held) * 100)}% ${held > 0 ? "less" : "more"}`) +
    tile("Matches found, last 10", pct(bf), pct(af), bf === 1 && af === 1 ? "Nothing missed" : `Missed: ${int(missed("baseline"))} and ${int(missed("adaptive"))}`) +
    tile("Busiest partition", times(busiest(b.work)), times(busiest(a.work)), "compared with the average one");

  const v = $("verdict");
  v.className = b.exact && a.exact ? "" : "some";
  v.innerHTML = b.exact && a.exact
    ? `<b>✓ Both outputs match the true result exactly</b> (${int(t.truth)} matches in this batch)`
    : `<b>✗ Late tuples were missed in this batch:</b> ${int(t.truth - b.matches)} matches by the baseline, ${int(t.truth - a.matches)} by the adaptive join, out of ${int(t.truth)}`;

  lineChart($("c-ms"), { value: (j, n) => ticks[j][n].ms, fmt: ms, axis: int, ref: { at: 1000 * status.tickSeconds, name: "Keeping up", label: `Keeping up: ${ms(1000 * status.tickSeconds)}` } });
  barChart($("c-work"));
  lineChart($("c-state"), { value: (j, n) => ticks[j][n].stateRows, fmt: compact });
  lineChart($("c-found"), { value: found, fmt: pct, axis: v => +(v * 100).toFixed(1) + "%", max: 1, min: lo => lo >= .96 ? .96 : lo >= .9 ? .9 : lo >= .8 ? .8 : 0 });
  lineChart($("c-late"), { value: (j, n) => ticks[j][n].latenessMs / 1000, fmt: v => v.toFixed(1) + " s", axis: v => +v.toFixed(1) + " s" });

  const s = t.settings, f = t.features;
  $("settings").innerHTML =
    `<div><dt>Lateness</dt><dd>${sec(a.latenessMs)}${f.lateness ? "" : " (fixed)"}</dd></div>` +
    `<div><dt>Pane size</dt><dd>${sec(s.paneMs)}${f.panes ? "" : " (fixed)"}</dd></div>` +
    `<div><dt>Split keys</dt><dd>${!f.skew ? "Splitting is off" : !s.hot.length ? "None needed" : `${s.hot.length}, hottest over ${Math.max(...s.hot.map(h => h.partitions.length))} partitions`}</dd></div>`;

  const log = [];
  for (let j = i; j >= 0 && log.length < 40; j--) for (const c of ticks[j].settings.changes)
    log.push(`<li><time>${at(ticks[j])}</time><b>${c.setting[0].toUpperCase() + c.setting.slice(1)}</b> ${esc(c.text)}</li>`);
  $("log").innerHTML = log.join("") || "<li>No changes yet</li>";
  if (document.querySelector("details").open) table();
}

const missed = name => ticks.slice(-10).reduce((s, t) => s + t.truth - t[name].matches, 0);

function table() {
  const cols = ["Time", "Input tuples", "True matches"].concat(...["Baseline", "Adaptive"].map(n => ["batch ms", "held", "matches", "busiest", "lateness"].map(c => `${n} ${c}`)));
  $("table").innerHTML = `<thead><tr>${cols.map(c => `<th scope="col">${c}</th>`).join("")}</tr></thead><tbody>` +
    ticks.slice(-30).reverse().map(t => `<tr><td>${at(t)}</td><td>${int(t.inputRows)}</td><td>${int(t.truth)}</td>` +
      SERIES.map(([n]) => [int(t[n].ms), int(t[n].stateRows), int(t[n].matches), times(busiest(t[n].work)), sec(t[n].latenessMs)].map(c => `<td>${c}</td>`).join("")).join("") + "</tr>").join("") + "</tbody>";
}

function renderStatus() {
  const s = status, g = s.guide, replay = s.mode === "replay";
  $("phase").textContent = replay ? "Recording of an earlier live run" : { starting: "Starting", warming: "Warming up", running: "Live", paused: "Paused", error: "Stopped" }[s.phase];
  $("waiting-text").textContent = s.phase === "error" ? `The demo stopped.\n${s.message}\nRestart it with ./run-demo.sh` : s.message || "Waiting for the first batch";
  $("waiting").classList.toggle("failed", s.phase === "error");
  if (s.phase === "error") { $("board").hidden = true; $("waiting").hidden = false; }
  const busy = !["running", "paused"].includes(s.phase);
  $("guide").disabled = busy;
  $("guide").textContent = replay ? "Play again" : g ? "Restart guided demo" : "Start guided demo";
  $("pause").disabled = busy;
  if (!replay) $("pause").textContent = s.phase === "paused" ? "Resume" : "Pause";
  ["input-controls", "feature-controls", "baseline-controls"].forEach(id => $(id).disabled = busy || replay);

  $("step").hidden = !g;
  if (g) {
    $("step-count").textContent = `Step ${g.step} of ${g.steps}`;
    $("step-title").textContent = g.title;
    $("step-caption").textContent = g.caption;
    $("step-progress").style.width = 100 * (1 - g.ticksLeft / g.ticks) + "%";
  }
  if (!dirty) {
    $("rate").value = s.workload.rate; $("zipf").value = s.workload.zipf;
    $("late").value = s.workload.lateFraction * 100; $("delay").value = s.workload.meanDelayMs || 2000;
    for (const f of ["lateness", "skew", "panes"]) $(f).checked = s.features[f];
    labels();
  }
  if (document.activeElement !== $("fixed")) $("fixed").value = s.baselineLatenessMs;
  $("per-batch").textContent = `for ${s.tickSeconds === 1 ? "1 second" : s.tickSeconds + " seconds"} of data`;
  $("setup").innerHTML = `Two tuples match when they share a key and are within ${s.windowMs / 1000} s. ${int(s.keys)} keys, ${s.partitions} partitions, ${esc(s.runsOn)}.` +
    (s.links.length && !replay ? " Open: " + s.links.map(l => `<a href="${esc(l.url)}" target="_blank" rel="noopener">${esc(l.label)}</a>`).join(", ") : "");
}

// ---------- controls ----------
let dirty = false, timer = 0;
function labels() {
  $("rate-out").textContent = int($("rate").value);
  const z = +$("zipf").value;
  $("zipf-out").textContent = z === 0 ? "None" : z.toFixed(1);
  $("late-out").textContent = $("late").value + "%";
  $("delay-out").textContent = sec(+$("delay").value);
}
async function post(path, body) {
  try {
    const r = await fetch(path, { method: "POST", body: JSON.stringify(body) });
    $("control-error").textContent = r.ok ? "" : await r.text();
  } catch { $("control-error").textContent = "The demo is not responding. Is ./run-demo.sh still running?"; }
}
document.querySelectorAll("#input-controls input, #feature-controls input").forEach(el => el.addEventListener("input", () => {
  dirty = true; labels(); clearTimeout(timer);
  timer = setTimeout(async () => {
    await post("/api/settings", {
      rate: +$("rate").value, zipf: +$("zipf").value, lateFraction: $("late").value / 100, meanDelayMs: +$("delay").value,
      panes: $("panes").checked, skew: $("skew").checked, lateness: $("lateness").checked });
    dirty = false;
  }, 250);
}));
let replayPaused = false;
$("guide").onclick = () => { replayPaused = false; if (status.mode === "replay") $("pause").textContent = "Pause"; post("/api/action", { action: "guide" }); };
$("pause").onclick = () => {
  if (status.mode === "replay") { replayPaused = !replayPaused; $("pause").textContent = replayPaused ? "Resume" : "Pause"; post("/api/action", { action: replayPaused ? "pause" : "resume" }); }
  else post("/api/action", { action: status.phase === "paused" ? "resume" : "pause" });
};
$("restart").onclick = () => post("/api/action", { action: "restart", baselineLatenessMs: +$("fixed").value });

function setTheme(t) { document.documentElement.dataset.theme = t; $("theme").textContent = t === "dark" ? "Light" : "Dark"; }
$("theme").onclick = () => setTheme(document.documentElement.dataset.theme === "dark" ? "light" : "dark");
setTheme(matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light");
document.querySelector("details").addEventListener("toggle", () => ticks.length && table());
new ResizeObserver(() => queue()).observe($("board"));

// ---------- live updates ----------
const queue = () => { if (!queued) { queued = true; requestAnimationFrame(render); } };
const source = new EventSource("/api/stream");
source.addEventListener("clear", () => { ticks = []; queue(); });
source.addEventListener("tick", e => {
  const t = JSON.parse(e.data);
  ticks.push(t); if (ticks.length > 400) ticks.shift(); queue();
});
source.addEventListener("status", e => { status = JSON.parse(e.data); renderStatus(); queue(); });
source.onerror = () => { $("phase").textContent = "Connection lost, retrying"; };
