// LOST UPDATE — a multiplayer game about race conditions on shared data.
//
// Everyone hammers ONE shared counter. Each increment is a real
// read-modify-write: a worker READS the value, "thinks" for a moment, then
// WRITES read+1. If two workers read the same value before either writes, one
// of the writes silently clobbers the other — a LOST UPDATE. The counter ends
// up lower than the number of clicks, and you can watch it happen live.
//
// Three modes (host toggles):
//   unsafe — no protection. Updates collide and get lost. (the lesson)
//   lock   — one lock serializes the read-modify-write. Correct, but workers wait.
//   cas    — optimistic: write only commits if the value hasn't changed since
//            you read it (compare-and-swap on a version). Correct, but retries.
//
// Run:  npm install  &&  npm start

const http = require("http");
const fs = require("fs");
const path = require("path");
const os = require("os");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3100;
const CLIENT = fs.readFileSync(path.join(__dirname, "client.html"));

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
  res.end(CLIENT);
});
const wss = new WebSocketServer({ server });

// ---------------------------------------------------------------------------
// Shared state
// ---------------------------------------------------------------------------
const game = {
  mode: "unsafe", // unsafe | lock | cas
  thinkMs: 1200, // length of the read->write window (where collisions happen)
  value: 0, // the shared counter
  version: 0, // bumped on every committed write (for CAS)
  attempts: 0, // increment clicks accepted (= transactions started)
  resolved: 0, // transactions that committed
  retries: 0, // CAS retries (optimistic conflicts)
  players: new Map(), // id -> player
  hostId: null,
  lock: { holder: null, queue: [] }, // for lock mode (holds player ids)
};

let nextId = 1;
const timers = new Set(); // track think timers so reset can cancel them
function later(fn, ms) {
  const t = setTimeout(() => {
    timers.delete(t);
    fn();
  }, ms);
  timers.add(t);
  return t;
}

function newPlayer(ws, name) {
  return { id: "p" + nextId++, ws, name: name || "Worker", clicks: 0, retries: 0, inflight: null };
}

function broadcast(obj) {
  const msg = JSON.stringify(obj);
  for (const p of game.players.values()) if (p.ws.readyState === 1) p.ws.send(msg);
}

let dirty = false;
const mark = () => { dirty = true; };

function publicState() {
  const inflight = [];
  for (const p of game.players.values()) {
    if (p.inflight) {
      inflight.push({
        id: p.id,
        name: p.name,
        phase: p.inflight.phase, // waiting | thinking | retrying
        readValue: p.inflight.readValue,
        willWrite: p.inflight.readValue + 1,
      });
    }
  }
  const players = [...game.players.values()]
    .map((p) => ({ id: p.id, name: p.name, clicks: p.clicks, retries: p.retries, busy: !!p.inflight }))
    .sort((a, b) => b.clicks - a.clicks);

  const lostUpdates = Math.max(0, game.resolved - game.value);

  return {
    type: "state",
    mode: game.mode,
    thinkMs: game.thinkMs,
    value: game.value,
    attempts: game.attempts,
    resolved: game.resolved,
    lostUpdates,
    retries: game.retries,
    inflight,
    players,
    hostId: game.hostId,
    lock: { holder: game.lock.holder, queueLen: game.lock.queue.length },
  };
}

// ---------------------------------------------------------------------------
// Transaction logic
// ---------------------------------------------------------------------------
function startTxn(p) {
  if (p.inflight) return; // one in-flight transaction per worker
  p.clicks++;
  game.attempts++;
  if (game.mode === "unsafe") beginUnsafe(p);
  else if (game.mode === "lock") beginLock(p);
  else beginCas(p);
  mark();
}

// --- UNSAFE: blind read-modify-write, last writer wins ---
function beginUnsafe(p) {
  const txn = { phase: "thinking", readValue: game.value };
  p.inflight = txn;
  later(() => {
    if (p.inflight !== txn) return;
    const before = game.value;
    const clobbered = Math.max(0, before - txn.readValue); // updates we are about to erase
    game.value = txn.readValue + 1; // overwrite — this is the bug
    game.resolved++;
    p.inflight = null;
    if (clobbered > 0) {
      broadcast({ type: "loss", text: `${p.name} read ${txn.readValue}, wrote ${txn.readValue + 1} — clobbered ${clobbered} update(s) that landed in between.` });
    }
    mark();
  }, game.thinkMs);
}

// --- LOCK: serialize the whole read-modify-write ---
function beginLock(p) {
  const txn = { phase: "waiting", readValue: 0 };
  p.inflight = txn;
  if (game.lock.holder === null && game.lock.queue.length === 0) acquire(p);
  else game.lock.queue.push(p.id);
}
function acquire(p) {
  game.lock.holder = p.id;
  const txn = p.inflight;
  txn.phase = "thinking";
  txn.readValue = game.value;
  later(() => {
    if (p.inflight !== txn) return releaseLock(p);
    game.value = txn.readValue + 1;
    game.resolved++;
    p.inflight = null;
    releaseLock(p);
    mark();
  }, game.thinkMs);
}
function releaseLock(p) {
  if (game.lock.holder !== p.id) return;
  game.lock.holder = null;
  while (game.lock.queue.length) {
    const np = game.players.get(game.lock.queue.shift());
    if (np && np.inflight) { acquire(np); break; }
  }
  mark();
}

// --- CAS: optimistic, retry on version conflict ---
function beginCas(p) {
  const txn = { phase: "thinking", readValue: game.value, readVersion: game.version };
  p.inflight = txn;
  scheduleCas(p, txn);
}
function scheduleCas(p, txn) {
  later(() => {
    if (p.inflight !== txn) return;
    if (game.version === txn.readVersion) {
      // no one changed it since we read -> commit
      game.value = txn.readValue + 1;
      game.version++;
      game.resolved++;
      p.inflight = null;
    } else {
      // conflict: someone committed first -> re-read and retry
      game.retries++;
      p.retries++;
      txn.phase = "retrying";
      txn.readValue = game.value;
      txn.readVersion = game.version;
      scheduleCas(p, txn);
    }
    mark();
  }, game.thinkMs);
}

// ---------------------------------------------------------------------------
// Controls
// ---------------------------------------------------------------------------
function resetCounter() {
  for (const t of timers) clearTimeout(t);
  timers.clear();
  game.value = 0;
  game.version = 0;
  game.attempts = 0;
  game.resolved = 0;
  game.retries = 0;
  game.lock = { holder: null, queue: [] };
  for (const p of game.players.values()) {
    p.clicks = 0;
    p.retries = 0;
    p.inflight = null;
  }
  mark();
}
function setMode(m) {
  if (!["unsafe", "lock", "cas"].includes(m)) return;
  game.mode = m;
  resetCounter(); // clean slate so the comparison is fair
}

// ---------------------------------------------------------------------------
// Connections
// ---------------------------------------------------------------------------
wss.on("connection", (ws) => {
  let player = null;
  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }
    switch (msg.type) {
      case "join":
        player = newPlayer(ws, String(msg.name || "Worker").slice(0, 16));
        game.players.set(player.id, player);
        if (!game.hostId) game.hostId = player.id;
        ws.send(JSON.stringify({ type: "joined", id: player.id, hostId: game.hostId }));
        mark();
        break;
      case "increment":
        if (player) startTxn(player);
        break;
      case "mode":
        if (player && player.id === game.hostId) setMode(msg.mode);
        break;
      case "reset":
        if (player && player.id === game.hostId) resetCounter();
        break;
      case "think":
        if (player && player.id === game.hostId) {
          game.thinkMs = Math.max(200, Math.min(3000, msg.thinkMs | 0));
          mark();
        }
        break;
    }
  });
  ws.on("close", () => {
    if (!player) return;
    if (game.lock.holder === player.id) releaseLock(player);
    game.lock.queue = game.lock.queue.filter((id) => id !== player.id);
    game.players.delete(player.id);
    if (game.hostId === player.id) game.hostId = game.players.size ? [...game.players.keys()][0] : null;
    mark();
  });
});

// steady ~12fps flush so live read/write cards animate without flooding
setInterval(() => {
  if (dirty) { dirty = false; broadcast(publicState()); }
}, 80);

server.listen(PORT, () => {
  const urls = [];
  const nets = os.networkInterfaces();
  for (const name of Object.keys(nets))
    for (const net of nets[name])
      if (net.family === "IPv4" && !net.internal) urls.push(`http://${net.address}:${PORT}`);
  console.log("\n  🧮  LOST UPDATE is running!\n");
  console.log(`  On this machine:   http://localhost:${PORT}`);
  if (urls.length) {
    console.log("  Share with juniors (same Wi-Fi):");
    urls.forEach((u) => console.log("     " + u));
  }
  console.log("\n  First to join is the host (picks the mode). Start in UNSAFE and watch updates vanish.\n");
});
