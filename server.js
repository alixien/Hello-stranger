// Hello Stranger: matching + relay server.  Run: npm install && npm start
const http = require("http"), fs = require("fs"), path = require("path");
const { WebSocketServer } = require("ws");
const crypto = require("crypto");

const PORT = process.env.PORT || 3000;
const GENDERS = ["Male", "Female", "Nonbinary", "Other"];
const BAN_AFTER_REPORTS = 3, BAN_MS = 60 * 60 * 1000;

const sendFile = (res, name) => {
  try {
    const body = fs.readFileSync(path.join(__dirname, "public", name));
    res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
    res.end(body);
  } catch (e) { res.writeHead(404); res.end("Not found"); }   // a missing file never crashes the server
};
const server = http.createServer((req, res) => {
  const url = req.url.split("?")[0];
  if (url === "/" || url.startsWith("/index")) sendFile(res, "index.html");
  else if (url === "/ad.html") sendFile(res, "ad.html");
  else { res.writeHead(404); res.end("Not found"); }
});
const wss = new WebSocketServer({ server, path: "/ws", maxPayload: 2048 });

let queue = [];
const reports = new Map(), bans = new Map();

const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const clean = (s, n) => String(s || "").replace(/[\u0000-\u001f<>]/g, "").trim().slice(0, n);
// Real numbers only. Each stat is hidden until it passes its threshold.
const SHOW_ONLINE_FROM = +process.env.SHOW_ONLINE_FROM || 50;
const SHOW_CHATS_FROM = +process.env.SHOW_CHATS_FROM || 25;
let chatsToday = 0, day = new Date().toDateString();
const online = () => {
  if (day !== new Date().toDateString()) { day = new Date().toDateString(); chatsToday = 0; }
  const n = wss.clients.size;
  const msg = { t: "stats", online: n >= SHOW_ONLINE_FROM ? n : null, chats: chatsToday >= SHOW_CHATS_FROM ? chatsToday : null };
  for (const c of wss.clients) send(c, msg);
};

function unpair(ws, notify) {
  queue = queue.filter(x => x !== ws);
  const p = ws.partner;
  if (p) { p.partner = null; ws.partner = null; if (notify) send(p, { t: "partner_left" }); }
}
// ---- Locked chats: both agreed to keep chatting. No sign-up: a random token kept in the browser lets either side come back. ----
const locks = new Map();               // token -> { ws, name, gender, peer, timer }
const GRACE_MS = 5 * 60 * 1000;        // how long a dropped person can rejoin
function dissolve(token, except, silent) {
  const l = locks.get(token); if (!l) return;
  for (const t of [token, l.peer]) {
    const x = locks.get(t); if (!x) continue;
    clearTimeout(x.timer); locks.delete(t);
    if (x.ws) { x.ws.token = null; x.ws.wantLock = false; x.ws.partner = null; if (!silent && x.ws !== except) send(x.ws, { t: "partner_left" }); }
  }
}
function resume(ws, m) {
  const t = String(m.token || ""), l = locks.get(t), pl = l && locks.get(l.peer);
  if (!l || !pl || l.ws) return send(ws, { t: "resume_failed" });
  clearTimeout(l.timer); l.ws = ws; ws.token = t; ws.name = l.name; ws.gender = l.gender; ws.joined = true;
  send(ws, { t: "resumed", name: pl.name, gender: pl.gender, peerOnline: !!pl.ws });
  if (pl.ws) { ws.partner = pl.ws; pl.ws.partner = ws; send(pl.ws, { t: "peer_back" }); }
  online();
}

function enqueue(ws) {
  unpair(ws, true);
  ws.wantLock = false;
  let best = -1, bi = -1;
  queue.forEach((o, i) => {
    const s = o.interests.filter(x => ws.interests.includes(x)).length;
    if (s > best) { best = s; bi = i; }
  });
  if (bi < 0) { queue.push(ws); return send(ws, { t: "waiting" }); }
  const p = queue.splice(bi, 1)[0];
  ws.partner = p; p.partner = ws;
  chatsToday++; online();
  const shared = ws.interests.filter(x => p.interests.includes(x));
  send(ws, { t: "matched", name: p.name, gender: p.gender, shared });
  send(p,  { t: "matched", name: ws.name, gender: ws.gender, shared });
}

wss.on("connection", (ws, req) => {
  ws.ip = (req.headers["x-forwarded-for"] || req.socket.remoteAddress || "").split(",")[0].trim();
  if ((bans.get(ws.ip) || 0) > Date.now()) { send(ws, { t: "banned" }); return ws.close(); }
  ws.partner = null; ws.joined = false; ws.interests = []; ws.stamps = []; ws.alive = true;
  ws.on("pong", () => { ws.alive = true; });
  online();

  ws.on("message", raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    const now = Date.now();
    ws.stamps = ws.stamps.filter(t => now - t < 3000);
    if (ws.stamps.length >= 8) return;            // rate limit
    ws.stamps.push(now);

    if (m.t === "resume") { resume(ws, m); }
    else if (m.t === "join") {
      ws.name = clean(m.name, 16) || "Anonymous";
      ws.gender = GENDERS.includes(m.gender) ? m.gender : "Other";
      ws.interests = (Array.isArray(m.interests) ? m.interests : []).slice(0, 8).map(x => clean(x, 20));
      ws.joined = true;
      enqueue(ws);
    } else if (!ws.joined) { return; }
    else if (m.t === "msg" && ws.partner) {
      const text = clean(m.text, 300);
      if (text) send(ws.partner, { t: "msg", text });
    }
    else if (m.t === "msg" && ws.token) { send(ws, { t: "info", text: "Stranger is offline. They have 5 minutes to come back." }); }
    else if (m.t === "next") {
      if (ws.token) return send(ws, { t: "info", text: "This chat is locked. End it first if you want to move on." });
      enqueue(ws);
    }
    else if (m.t === "leave") { if (ws.token) dissolve(ws.token, ws); else unpair(ws, true); }
    else if (m.t === "lock_req" && ws.partner && !ws.token) {
      const p = ws.partner; ws.wantLock = true;
      if (p.wantLock) {
        const a = crypto.randomBytes(16).toString("hex"), b = crypto.randomBytes(16).toString("hex");
        locks.set(a, { ws, name: ws.name, gender: ws.gender, peer: b, timer: null });
        locks.set(b, { ws: p, name: p.name, gender: p.gender, peer: a, timer: null });
        ws.token = a; p.token = b; ws.wantLock = p.wantLock = false;
        send(ws, { t: "locked", token: a }); send(p, { t: "locked", token: b });
      } else { send(p, { t: "lock_offer" }); send(ws, { t: "lock_pending" }); }
    }
    else if (m.t === "lock_no" && ws.partner && !ws.token) {
      ws.wantLock = false; ws.partner.wantLock = false; send(ws.partner, { t: "lock_declined" });
    }
    else if (m.t === "report" && ws.partner) {
      const p = ws.partner, n = (reports.get(p.ip) || 0) + 1;
      reports.set(p.ip, n);
      if (ws.token) dissolve(ws.token, ws, true);
      unpair(ws, false); send(p, { t: "partner_left" });
      send(ws, { t: "reported" });
      if (n >= BAN_AFTER_REPORTS) { bans.set(p.ip, Date.now() + BAN_MS); send(p, { t: "banned" }); p.close(); }
    }
  });
  ws.on("close", () => {
    const l = ws.token && locks.get(ws.token);
    if (l) {                                        // locked chat: keep the seat for a few minutes
      const p = ws.partner; l.ws = null; ws.partner = null;
      if (p) { p.partner = null; send(p, { t: "peer_offline" }); }
      const tok = ws.token; l.timer = setTimeout(() => dissolve(tok, null), GRACE_MS);
    } else unpair(ws, true);
    online();
  });
});

setInterval(() => {                                // drop dead connections
  for (const c of wss.clients) { if (!c.alive) { c.terminate(); continue; } c.alive = false; c.ping(); }
}, 30000);

server.listen(PORT, () => console.log("Hello Stranger running on http://localhost:" + PORT));
