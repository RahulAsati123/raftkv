"use strict";

// ---------------------------------------------------------------------------
// Load the Go program (raftkv.wasm). It defines window.raftkv when ready.

const go = new Go();
async function loadWasm() {
  try {
    const res = await WebAssembly.instantiateStreaming(fetch("raftkv.wasm"), go.importObject);
    return res.instance;
  } catch (e) {
    // Fallback for servers that do not send Content-Type: application/wasm.
    const buf = await (await fetch("raftkv.wasm")).arrayBuffer();
    return (await WebAssembly.instantiate(buf, go.importObject)).instance;
  }
}
window.addEventListener("raftkv-ready", start, { once: true });
loadWasm().then((inst) => go.run(inst)).catch((err) => {
  document.getElementById("loading").textContent = "Could not load the demo: " + err;
});

// ---------------------------------------------------------------------------
// Layout

const N = 5;
const SVGNS = "http://www.w3.org/2000/svg";
const ring = document.getElementById("ring");
const CX = 320, CY = 200, R = 150, NODE_R = 36;
const pos = {};
for (let i = 0; i < N; i++) {
  const a = (-90 + i * (360 / N)) * Math.PI / 180;
  pos["s" + i] = { x: CX + R * Math.cos(a), y: CY + R * Math.sin(a) };
}
pos.client = { x: CX, y: CY };

const ROLE_COLOR = { leader: "var(--leader)", follower: "var(--follower)", candidate: "var(--candidate)" };
// Term colors avoid the role and message colors (blue, gold, orange, red, purple).
const TERM_COLORS = ["#5d6673", "#1f8a4c", "#0f8b8d", "#2b4c7e", "#b4478c", "#6b7f1f", "#8a5a44", "#3d7ea6"];
const termColor = (t) => TERM_COLORS[t % TERM_COLORS.length];
const MSG_COLOR = {
  AppendEntries: "var(--follower)", RequestVote: "var(--candidate)",
  InstallSnapshot: "var(--snap)", Get: "var(--client)", PutAppend: "var(--client)",
};

function el(tag, attrs, parent) {
  const e = document.createElementNS(SVGNS, tag);
  for (const k in attrs) e.setAttribute(k, attrs[k]);
  if (parent) parent.appendChild(e);
  return e;
}

// Static SVG: links, client, nodes, and a layer for moving messages.
const links = el("g", {}, ring);
for (let i = 0; i < N; i++) for (let j = i + 1; j < N; j++) {
  el("line", { x1: pos["s" + i].x, y1: pos["s" + i].y, x2: pos["s" + j].x, y2: pos["s" + j].y,
    stroke: "#e6e9ed", "stroke-width": 1 }, links);
}
const clientG = el("g", {}, ring);
el("rect", { x: CX - 30, y: CY - 14, width: 60, height: 28, rx: 6, fill: "#fff", stroke: "var(--client)", "stroke-width": 1.5 }, clientG);
el("text", { x: CX, y: CY + 4, "text-anchor": "middle", "font-size": 12, fill: "var(--client)", "font-weight": 600 }, clientG).textContent = "client";

const msgLayer = el("g", {}, ring);
const nodeEls = [];
for (let i = 0; i < N; i++) {
  const p = pos["s" + i];
  const g = el("g", { style: "cursor:pointer" }, ring);
  const halo = el("circle", { cx: p.x, cy: p.y, r: NODE_R + 7, fill: "none", stroke: "transparent", "stroke-width": 2.5 }, g);
  const body = el("circle", { cx: p.x, cy: p.y, r: NODE_R, fill: "var(--follower)" }, g);
  const label = el("text", { x: p.x, y: p.y - 3, "text-anchor": "middle", "font-size": 16, "font-weight": 700, fill: "#fff" }, g);
  label.textContent = "S" + i;
  const sub = el("text", { x: p.x, y: p.y + 14, "text-anchor": "middle", "font-size": 11, fill: "#fff" }, g);
  const note = el("text", { x: p.x, y: p.y + NODE_R + 22, "text-anchor": "middle", "font-size": 11, fill: "var(--muted)" }, g);
  g.addEventListener("click", () => toggleCrash(i));
  const title = el("title", {}, g);
  nodeEls.push({ halo, body, sub, note, title });
}

// ---------------------------------------------------------------------------
// Message animation

let activeDots = 0;
function animateMessage(ev) {
  const a = pos[ev.From], b = pos[ev.To];
  if (!a || !b || activeDots > 80) return;
  activeDots++;
  const dot = el("circle", { r: 5, fill: ev.Delivered ? (MSG_COLOR[ev.Method] || "#333") : "var(--bad)" }, msgLayer);
  const dur = 550, reach = ev.Delivered ? 1 : 0.55, t0 = performance.now();
  function frame(now) {
    const k = Math.min(1, (now - t0) / dur);
    const f = k * reach;
    dot.setAttribute("cx", a.x + (b.x - a.x) * f);
    dot.setAttribute("cy", a.y + (b.y - a.y) * f);
    if (!ev.Delivered) dot.setAttribute("opacity", 1 - k * 0.8);
    if (k < 1) requestAnimationFrame(frame);
    else { dot.remove(); activeDots--; }
  }
  requestAnimationFrame(frame);
}

// ---------------------------------------------------------------------------
// Rendering

const nodesDiv = document.getElementById("nodes");
let state = null;

function render(st) {
  state = st;
  for (const n of st.nodes) {
    const e = nodeEls[n.id];
    const s = n.status;
    if (!n.alive) {
      e.body.setAttribute("fill", "var(--dead)");
      e.sub.textContent = "crashed";
      e.title.textContent = "S" + n.id + " is crashed. Click to restart it.";
    } else {
      e.body.setAttribute("fill", ROLE_COLOR[s.Role]);
      e.sub.textContent = "term " + s.Term;
      e.title.textContent = "S" + n.id + " (" + s.Role + "). Click to crash it.";
    }
    const cut = n.alive && !n.connected, split = n.alive && n.group === 1;
    e.halo.setAttribute("stroke", split ? "var(--bad)" : cut ? "var(--dead)" : "transparent");
    e.halo.setAttribute("stroke-dasharray", split || cut ? "5 4" : "");
    e.note.textContent = split ? "partitioned (minority)" : cut ? "disconnected" : n.alive && s.Role === "leader" ? "leader" : "";
  }
  nodesDiv.innerHTML = st.nodes.map(card).join("");
}

function card(n) {
  const s = n.status;
  const role = n.alive ? s.Role : "crashed";
  const color = n.alive ? ROLE_COLOR[s.Role] : "var(--dead)";
  let body;
  if (!n.alive) {
    body = `<div class="meta">Down. Its log and term are saved on "disk" and come back on restart.</div>`;
  } else {
    const snap = s.SnapIndex > 0 ? `<i class="snap" title="snapshot through #${s.SnapIndex}">≤${s.SnapIndex}</i>` : "";
    const boxes = n.log.map((e) =>
      `<i style="--c:${termColor(e.term)}" class="${e.index > s.CommitIndex ? "uncommitted" : ""}" title="#${e.index} term ${e.term}: ${esc(e.cmd)}${e.index > s.CommitIndex ? " (not committed)" : ""}">${e.index}</i>`).join("");
    const data = Object.keys(n.data).sort().map((k) => `${esc(k)}=${esc(n.data[k])}`).join("<br>") || `<span class="meta">(empty)</span>`;
    body = `<div class="meta">term ${s.Term} · commit ${s.CommitIndex} / last ${s.LastIndex}</div>
      <div class="log">${snap}${boxes}</div>
      <div class="data">${data}</div>`;
  }
  const crashBtn = n.alive
    ? `<button class="danger" onclick="act('crash',${n.id})">Crash</button>`
    : `<button onclick="act('restart',${n.id})">Restart</button>`;
  const netBtn = !n.alive ? "" : n.connected
    ? `<button onclick="act('disconnect',${n.id})">Disconnect</button>`
    : `<button onclick="act('connect',${n.id})">Reconnect</button>`;
  return `<div class="card"><h3>S${n.id} <span class="badge" style="--c:${color}">${role}</span></h3>${body}
    <div class="actions">${crashBtn}${netBtn}</div></div>`;
}

function esc(s) {
  return String(s).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
}

// ---------------------------------------------------------------------------
// Narration: turn state changes into sentences

const narration = document.getElementById("narration");
const t0 = Date.now();
function say(text) {
  const li = document.createElement("li");
  const secs = ((Date.now() - t0) / 1000).toFixed(1);
  li.innerHTML = `<time>${secs}s</time>${text}`;
  narration.prepend(li);
  while (narration.children.length > 80) narration.lastChild.remove();
}

let prev = null, maxCommit = 0;
function narrate(st) {
  if (prev) {
    for (const n of st.nodes) {
      const p = prev.nodes[n.id], s = n.status, ps = p.status;
      if (!n.alive || !p.alive) continue;
      if (s.Role === "candidate" && (ps.Role !== "candidate" || s.Term > ps.Term)) {
        say(`<b>S${n.id}</b> heard no leader before its timeout and started an election for <b>term ${s.Term}</b>.`);
      }
      if (s.Role === "leader" && ps.Role !== "leader") {
        // Elections are often quicker than one poll, so the candidate step may not have been seen.
        const ran = ps.Role === "candidate" ? "" : ` timed out waiting for a leader, ran for election in term ${s.Term},`;
        say(`<b>S${n.id}</b>${ran} won a majority of votes and is the <b>leader for term ${s.Term}</b>.`);
      }
      if (ps.Role === "leader" && s.Role !== "leader") {
        say(`<b>S${n.id}</b> saw a higher term (${s.Term}) and stepped down to follower.`);
      }
      if (s.SnapIndex > ps.SnapIndex) {
        const received = st.events.some((e) => e.Method === "InstallSnapshot" && e.To === "s" + n.id && e.Delivered);
        say(received
          ? `<b>S${n.id}</b> was too far behind to replay the log, so the leader sent it a <b>snapshot</b> through #${s.SnapIndex}.`
          : `S${n.id} took a snapshot through #${s.SnapIndex} and dropped the older log entries.`);
      }
    }
  }
  // Newly committed entries, described from the leader's log.
  const alive = st.nodes.filter((n) => n.alive);
  const leader = alive.find((n) => n.status.Role === "leader" && n.connected && n.group === 0) || alive[0];
  const commit = Math.max(0, ...alive.map((n) => n.status.CommitIndex));
  if (leader && commit > maxCommit) {
    const fresh = leader.log.filter((e) => e.index > maxCommit && e.index <= commit);
    if (commit - maxCommit <= 3 && fresh.length === commit - maxCommit) {
      for (const e of fresh) say(`Entry <b>#${e.index}</b> <code>${esc(e.cmd)}</code> is on a majority: <b>committed</b>.`);
    } else {
      say(commit - maxCommit === 1
        ? `Entry <b>#${commit}</b> committed on a majority.`
        : `Entries <b>#${maxCommit + 1}–#${commit}</b> committed on a majority.`);
    }
    maxCommit = commit;
  }
  prev = st;
}

// ---------------------------------------------------------------------------
// Controls

const ACTION_TEXT = {
  crash: (i) => `You crashed <b>S${i}</b>.`,
  restart: (i) => `You restarted <b>S${i}</b>. It reloads its saved log and term, then catches up from the leader.`,
  disconnect: (i) => `You disconnected <b>S${i}</b> from the network.`,
  connect: (i) => `You reconnected <b>S${i}</b>.`,
};

function act(fn, i) {
  window.raftkv[fn](i);
  say(ACTION_TEXT[fn](i));
  poll();
}
window.act = act;

function toggleCrash(i) {
  if (!state) return;
  act(state.nodes[i].alive ? "crash" : "restart", i);
}

const results = document.getElementById("results");
function runOp(label, promise) {
  const li = document.createElement("li");
  li.innerHTML = `<code>${esc(label)}</code> <span class="pending">waiting for a majority…</span>`;
  results.prepend(li);
  const t = performance.now();
  promise.then((v) => {
    const ms = Math.round(performance.now() - t);
    li.innerHTML = `<code>${esc(label)}</code> <span class="done">→ ${v === "OK" ? "OK" : esc(JSON.stringify(v))}</span> <span class="meta">${ms} ms</span>`;
  });
}

function start() {
  document.getElementById("loading").remove();
  const key = () => document.getElementById("key").value.trim() || "key";
  const val = () => document.getElementById("value").value;
  document.getElementById("put").onclick = () => runOp(`put(${key()}, ${val()})`, raftkv.put(key(), val()));
  document.getElementById("append").onclick = () => runOp(`append(${key()}, ${val()})`, raftkv.append(key(), val()));
  document.getElementById("get").onclick = () => runOp(`get(${key()})`, raftkv.get(key()));
  document.getElementById("writes").onclick = () => runOp("10 random writes", raftkv.randomWrites(10));
  document.getElementById("crashLeader").onclick = () => {
    const err = raftkv.crashLeader();
    say(err ? err : "You crashed the leader. The followers will time out and elect a new one.");
    poll();
  };
  document.getElementById("partitionLeader").onclick = () => {
    const err = raftkv.partitionLeader();
    say(err ? err : "You cut the leader and one follower off from the other three. The minority cannot commit; the majority will elect a new leader.");
    poll();
  };
  document.getElementById("heal").onclick = () => { raftkv.heal(); say("You healed the network. Every server can reach every other again."); poll(); };
  document.getElementById("unreliable").onchange = (e) => {
    raftkv.setUnreliable(e.target.checked);
    say(e.target.checked ? "The network now drops 10% of messages and delays the rest. Raft retries; correctness does not depend on delivery." : "The network is reliable again.");
  };
  say("Five servers started. All are followers in term 0; the first to time out will start an election.");
  poll();
  setInterval(poll, 150);
}

function poll() {
  const st = JSON.parse(window.raftkv.state());
  for (const ev of st.events) animateMessage(ev);
  narrate(st);
  render(st);
}
