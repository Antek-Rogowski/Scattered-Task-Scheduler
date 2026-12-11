"use strict";

// ------------------------------------------------------------ narzędzia

const $ = (sel) => document.querySelector(sel);

const esc = (value) =>
  String(value ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);

const PRIORITY_COLORS = ["#6b7280", "#7c8597", "#60a5fa", "#60a5fa", "#22d3ee", "#34d399", "#34d399", "#fbbf24", "#fb923c", "#f87171", "#ff4d6d"];
const priorityColor = (p) => PRIORITY_COLORS[Math.max(0, Math.min(10, p ?? 0))];

const EVENT_ICONS = {
  node_up: "🟢", node_down: "⚪", claimed: "📥", started: "▶️", finished: "✅", failed: "❌",
  retry: "🔁", invalid: "⚠️", takeover: "⚡", node_dead: "💀", fenced: "⛔", lost: "🚫", released: "⏏️",
};

function ago(iso) {
  if (!iso) return "–";
  const s = Math.max(0, Math.round((Date.now() - new Date(iso).getTime()) / 1000));
  if (s < 60) return `${s}s`;
  if (s < 3600) return `${Math.floor(s / 60)}m ${s % 60}s`;
  return `${Math.floor(s / 3600)}h ${Math.floor((s % 3600) / 60)}m`;
}

// Faza animacji liczona od zegara: po przerysowaniu DOM animacja nie „skacze” od początku.
const phase = (periodMs) => `animation-delay:-${(Date.now() % periodMs) / 1000}s`;
const PROGRESS = () => `<div class="progress"><i style="${phase(1300)}"></i></div>`;

const timeOf = (iso) => new Date(iso).toLocaleTimeString("pl-PL", { hour12: false });

function toast(html, kind = "") {
  const el = document.createElement("div");
  el.className = `toast ${kind}`;
  el.innerHTML = html;
  $("#toasts").appendChild(el);
  setTimeout(() => el.classList.add("out"), 5200);
  setTimeout(() => el.remove(), 5600);
}

// ------------------------------------------------------------ stan widoku

const seenCards = new Set();
const seenEvents = new Set();
const seenNodes = new Set();
let firstRender = true;
let lastState = null;

// ------------------------------------------------------------ KPI

function renderKpis(totals) {
  document.querySelectorAll(".kpi").forEach((tile) => {
    const value = totals[tile.dataset.key] ?? 0;
    const b = tile.querySelector("b");
    if (b.textContent !== String(value)) {
      b.textContent = value;
      tile.classList.remove("bump");
      void tile.offsetWidth; // restart animacji
      tile.classList.add("bump");
    }
  });
}

// ------------------------------------------------------------ węzły

const ECG_PATH =
  "M0 22 L40 22 L48 22 L54 10 L60 34 L66 4 L72 30 L78 22 L120 22 L128 22 L134 12 L140 32 L146 6 L152 28 L158 22 L200 22 L208 22 L214 10 L220 34 L226 4 L232 30 L238 22 L300 22";
const FLAT_PATH = "M0 22 L300 22";

function nodeCard(n) {
  const busy = n.running.length > 0 && n.health === "alive";
  const isNew = !seenNodes.has(n.node_id);
  seenNodes.add(n.node_id);
  const classes = ["node", n.health, busy ? "busy" : "", isNew && !firstRender ? "enter" : ""].join(" ");
  const dead = n.health === "dead" || n.health === "stopped";
  const jobs = dead
    ? (n.running.length
        ? `<div class="idle">ostatnio: ${n.running.map((r) => esc(r.job_id)).join(", ")}</div>`
        : `<div class="idle">—</div>`)
    : n.running.length
    ? n.running.map((r) => `
        <div class="job-line"><span class="job-id">▶ ${esc(r.job_id)}</span><span>${ago(r.started_at)}</span></div>
        <div class="card-cmd">${esc(r.command)}</div>
        ${PROGRESS()}`).join("")
    : `<div class="idle">czeka na zadanie…</div>`;
  const label = { alive: "aktywny", suspect: "podejrzany", dead: "martwy", stopped: "zatrzymany" }[n.health] ?? n.health;
  const silence = n.silence == null ? "" : ` · cisza ${n.silence.toFixed(1)}s`;
  const beatMs = busy ? 1100 : n.health === "suspect" ? 3000 : 1600;
  return `
    <div class="${classes}" data-id="${esc(n.node_id)}">
      <div class="node-top">
        <div class="node-name" title="${esc(n.node_id)}">⬢ ${esc(n.node_id)}</div>
        <span class="badge ${n.health}">${label}</span>
      </div>
      <div class="node-meta">${esc(n.host)} · pid ${n.pid} · seq ${n.seq}${silence}</div>
      <svg class="ecg" viewBox="0 0 300 44" preserveAspectRatio="none">
        <path class="grid" d="M0 11 H300 M0 22 H300 M0 33 H300"/>
        <path class="line" style="${phase(beatMs)}" d="${dead ? FLAT_PATH : ECG_PATH}"/>
      </svg>
      <div class="node-job">${jobs}</div>
      ${n.health === "dead" ? `<div class="dead-note">💀 brak heartbeatu: zadania zostały przejęte przez inne węzły</div>` : ""}
      <div class="node-stats">
        <span>✅ <b>${n.jobs_done}</b></span><span>❌ <b>${n.jobs_failed}</b></span>
        <span>⚡ <b>${n.takeovers}</b></span><span>sloty <b>${n.slots}</b></span>
      </div>
    </div>`;
}

function renderNodes(nodes) {
  const box = $("#nodes");
  if (!nodes.length) {
    box.innerHTML = `<div class="empty">Brak węzłów. Uruchom <code>scheduler node</code>.</div>`;
    return;
  }
  // Aktywne węzły dostają pełne karty. Martwe i zatrzymane inkarnacje trafiają na
  // kompaktowy „cmentarz”, żeby po wielu awariach nie zasłaniały działającego klastra.
  const active = nodes.filter((n) => n.health === "alive" || n.health === "suspect");
  const gone = nodes.filter((n) => n.health === "dead" || n.health === "stopped").slice(0, 16);
  const graveyard = gone.length
    ? `<div class="graveyard"><span class="graveyard-title">poprzednie inkarnacje</span>${gone.map((n) => `
        <span class="ghost ${n.health}" title="${esc(n.node_id)} · ${esc(n.host)}">
          ${n.health === "dead" ? "💀" : "○"} ${esc(n.node_id)}
          <small>✅ ${n.jobs_done} · ⚡ ${n.takeovers}</small></span>`).join("")}</div>`
    : "";
  box.innerHTML = (active.map(nodeCard).join("") || `<div class="empty">Brak aktywnych węzłów.</div>`) + graveyard;
}

// ------------------------------------------------------------ kanban

function card(key, html, extraClass = "", accent = "") {
  const isNew = !seenCards.has(key);
  seenCards.add(key);
  const anim = isNew && !firstRender ? " enter" : "";
  return `<div class="card${anim} ${extraClass}" data-job="${esc(key.split("|")[1])}" style="--accent:${accent}">${html}</div>`;
}

function renderBoard(state) {
  const q = state.queue.slice(0, 80).map((j) => card(
    `q|${j.job_id}|${j.gen}`,
    `<div class="card-top"><span class="card-id">${esc(j.job_id)}</span><span class="chip">P${j.priority}</span></div>
     <div class="card-cmd">${esc(j.command)}</div>
     <div class="card-meta"><span>⏱ ${ago(j.created_at)}</span>${j.attempt > 1 ? `<span class="tag warn">próba ${j.attempt}</span>` : ""}
     ${j.valid ? "" : `<span class="tag err">uszkodzony</span>`}<span>score ${j.score}</span></div>`,
    "", priorityColor(j.priority)));

  const r = state.running.map((j) => card(
    `r|${j.job_id}|${j.gen}`,
    `<div class="card-top"><span class="card-id">${esc(j.job_id)}</span><span class="chip">P${j.priority}</span></div>
     <div class="card-cmd">${esc(j.command)}</div>
     <div class="card-meta"><span>⬢ ${esc(j.node_id)}</span><span>⏱ ${ago(j.started_at)}</span>
     ${j.attempt > 1 ? `<span class="tag warn">próba ${j.attempt}</span>` : ""}
     ${j.orphaned ? `<span class="tag err">💀 węzeł martwy, czeka na przejęcie</span>` : ""}</div>
     ${PROGRESS()}`,
    j.orphaned ? "orphan" : "", "var(--blue)"));

  const done = state.recent.filter((j) => j.status === "done").map((j) => card(
    `d|${j.job_id}`,
    `<div class="card-top"><span class="card-id">${esc(j.job_id)}</span><span class="chip">${j.duration != null ? j.duration.toFixed(1) + "s" : ""}</span></div>
     <div class="card-meta"><span>⬢ ${esc(j.node_id ?? "–")}</span><span>${timeOf(j.finished_at)}</span>
     ${j.attempt > 1 ? `<span class="tag warn">po ${j.attempt} próbach</span>` : ""}</div>`,
    "", "var(--cyan)"));
  const failed = state.recent_failed.map((j) => card(
    `f|${j.job_id}`,
    `<div class="card-top"><span class="card-id">${esc(j.job_id)}</span><span class="chip">${j.status === "invalid" ? "INVALID" : "exit " + esc(j.exit_code ?? "?")}</span></div>
     <div class="card-cmd">${esc(j.error ?? "")}</div>
     <div class="card-meta"><span>⬢ ${esc(j.node_id ?? "–")}</span><span>${timeOf(j.finished_at)}</span><span>prób: ${j.attempt}</span></div>`,
    "", "var(--red)"));

  $("#col-queue").innerHTML = q.join("") || `<div class="empty">pusto ✨</div>`;
  $("#col-running").innerHTML = r.join("") || `<div class="empty">nic się nie wykonuje</div>`;
  $("#col-done").innerHTML = done.join("") || `<div class="empty">—</div>`;
  $("#col-failed").innerHTML = failed.join("") || `<div class="empty">bez błędów 🎉</div>`;
  $("#c-queue").textContent = state.totals.queued;
  $("#c-running").textContent = state.totals.running;
  $("#c-done").textContent = state.totals.done;
  $("#c-failed").textContent = state.totals.failed;
}

// ------------------------------------------------------------ wykres SVG

function renderChart(tp) {
  const W = 600, H = 200, padL = 28, padB = 22, n = tp.labels.length;
  const max = Math.max(4, ...tp.done.map((d, i) => d + tp.failed[i]));
  const step = (W - padL) / n, bw = step * 0.62;
  const y = (v) => (H - padB) * (1 - v / max);
  let bars = "", labels = "", grid = "";
  for (let g = 0; g <= 4; g++) {
    const v = Math.round((max / 4) * g), yy = y(v);
    grid += `<line class="gridline" x1="${padL}" x2="${W}" y1="${yy}" y2="${yy}"/><text class="axis" x="0" y="${yy + 3}">${v}</text>`;
  }
  tp.labels.forEach((label, i) => {
    const x = padL + i * step + (step - bw) / 2;
    const d = tp.done[i], f = tp.failed[i];
    bars += `<rect class="bar-ok" x="${x}" y="${y(d)}" width="${bw}" height="${H - padB - y(d)}" rx="3"><title>${label}: ${d} zakończonych</title></rect>`;
    if (f) bars += `<rect class="bar-bad" x="${x}" y="${y(d + f)}" width="${bw}" height="${y(d) - y(d + f)}" rx="3"><title>${label}: ${f} błędów</title></rect>`;
    if (i % 3 === 0 || i === n - 1) labels += `<text class="axis" x="${x + bw / 2}" y="${H - 6}" text-anchor="middle">${label}</text>`;
  });
  $("#chart").innerHTML = `
    <svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="none">
      <defs><linearGradient id="gOk" x1="0" x2="0" y1="0" y2="1">
        <stop offset="0%" stop-color="#22d3ee"/><stop offset="100%" stop-color="#6366f1" stop-opacity="0.55"/>
      </linearGradient></defs>
      ${grid}${bars}${labels}
    </svg>`;
}

// ------------------------------------------------------------ zdarzenia

function renderEvents(events) {
  const html = events.map((e) => {
    const key = `${e.ts}|${e.node_id}|${e.kind}|${e.job_id}`;
    const isNew = !seenEvents.has(key);
    seenEvents.add(key);
    if (isNew && !firstRender) notify(e);
    return `<li class="k-${e.kind}${isNew && !firstRender ? " enter" : ""}">
      <span class="ts">${timeOf(e.ts)}</span><span class="ico">${EVENT_ICONS[e.kind] ?? "•"}</span>
      <span class="who" title="${esc(e.node_id)}">${esc(e.node_id)}</span>
      <span class="job">${esc(e.job_id ?? "")}</span><span class="msg">${esc(e.message)}</span></li>`;
  });
  $("#events").innerHTML = html.join("");
}

function notify(e) {
  if (e.kind === "takeover") toast(`⚡ <b>Przejęcie</b>: ${esc(e.job_id)}<br><small>${esc(e.message)}</small>`);
  else if (e.kind === "node_dead") toast(`💀 <b>Węzeł martwy</b><br><small>${esc(e.message)}</small>`, "bad");
  else if (e.kind === "fenced") toast(`⛔ <b>Self-fencing</b> na ${esc(e.node_id)}<br><small>${esc(e.message)}</small>`, "bad");
  else if (e.kind === "node_up") toast(`🟢 <b>Nowy węzeł</b>: ${esc(e.node_id)}`, "good");
}

// ------------------------------------------------------------ całość

function render(state) {
  lastState = state;
  $("#shared-dir").textContent = state.shared_dir;
  renderKpis(state.totals);
  renderNodes(state.nodes);
  renderBoard(state);
  renderChart(state.throughput);
  renderEvents(state.events);
  firstRender = false;
}

function setLive(ok) {
  const el = $("#live");
  el.classList.toggle("offline", !ok);
  el.querySelector("span").textContent = ok ? "LIVE" : "brak połączenia";
}

async function poll() {
  try {
    const res = await fetch("/api/state");
    setLive(res.ok);
    if (res.ok) render(await res.json());
  } catch {
    setLive(false);
  }
}

function connect() {
  // ?poll wymusza zwykłe zapytania zamiast SSE (np. za proxy, które buforuje strumienie).
  if (new URLSearchParams(location.search).has("poll") || !window.EventSource) {
    poll();
    setInterval(poll, 1000);
    return;
  }
  const source = new EventSource("/api/stream");
  source.onmessage = (msg) => { setLive(true); render(JSON.parse(msg.data)); };
  source.onerror = () => { setLive(false); };  // EventSource sam ponawia połączenie
}

// ------------------------------------------------------------ formularz i log

$("#job-form").addEventListener("input", (e) => {
  if (e.target.name === "priority") $("#prio-out").textContent = e.target.value;
});

$("#job-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const data = Object.fromEntries(new FormData(e.target));
  const body = {
    command: data.command, priority: +data.priority, count: +data.count,
    timeout: +data.timeout, max_retries: +data.max_retries, name: data.name || null,
  };
  const res = await fetch("/api/jobs", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
  if (res.ok) {
    const { job_ids } = await res.json();
    toast(`➕ Dodano ${job_ids.length} zadań`, "good");
  } else {
    toast(`❌ Błąd: ${esc((await res.json()).detail?.[0]?.msg ?? res.statusText)}`, "bad");
  }
});

$("#demo-btn").addEventListener("click", async () => {
  const res = await fetch("/api/demo?count=10", { method: "POST" });
  if (res.ok) toast("🎲 Dodano 10 losowych zadań demo", "good");
});

let logTimer = null;
async function showLog(jobId) {
  $("#log-title").textContent = `📜 ${jobId}`;
  const load = async () => {
    const res = await fetch(`/api/jobs/${encodeURIComponent(jobId)}/log`);
    const body = $("#log-body");
    const atBottom = body.scrollTop + body.clientHeight >= body.scrollHeight - 20;
    body.textContent = res.ok ? await res.text() : "(brak logu, bo zadanie jeszcze nie wystartowało)";
    if (atBottom) body.scrollTop = body.scrollHeight;
  };
  await load();
  $("#log-dialog").showModal();
  clearInterval(logTimer);
  logTimer = setInterval(load, 1000);
}

document.addEventListener("click", (e) => {
  const c = e.target.closest(".card[data-job]");
  if (c) showLog(c.dataset.job);
});
$("#log-close").addEventListener("click", () => $("#log-dialog").close());
$("#log-dialog").addEventListener("close", () => clearInterval(logTimer));

// Liczniki czasu na kartach odświeżamy także między snapshotami.
setInterval(() => { if (lastState && !document.hidden) renderBoard(lastState); }, 1000);

connect();
