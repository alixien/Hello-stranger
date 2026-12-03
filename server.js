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
const PAGES = { "/": "index.html", "/ad.html": "ad.html", "/terms": "terms.html", "/privacy": "privacy.html" };
const server = http.createServer((req, res) => {
  const url = req.url.split("?")[0];
  if (url === "/health") { res.writeHead(200, { "Content-Type": "text/plain" }); return res.end("ok"); }  // for uptime pings
  const SITE = process.env.SITE_URL || "https://hello-stranger-chat-with-strangers.onrender.com";
  if (url === "/robots.txt") { res.writeHead(200, { "Content-Type": "text/plain" }); return res.end("User-agent: *\nAllow: /\nSitemap: " + SITE + "/sitemap.xml\n"); }
  if (url === "/sitemap.xml") {
    res.writeHead(200, { "Content-Type": "application/xml" });
    return res.end('<?xml version="1.0" encoding="UTF-8"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">' +
      ["/", "/terms", "/privacy"].map(p => "<url><loc>" + SITE + p + "</loc></url>").join("") + "</urlset>");
  }
  if (url === "/ntfy-test") {                     // open this address to test your phone alert
    res.writeHead(200, { "Content-Type": "text/plain" });
    if (!NTFY_TOPIC && !DISCORD_WEBHOOK) return res.end("No alert service is set up (add NTFY_TOPIC and/or DISCORD_WEBHOOK).");
    if (Date.now() - lastTest < 60000) return res.end("Wait a minute and try again.");
    lastTest = Date.now();
    return notify("Test alert from your server").then(r => res.end("Results: " + r.join(", ")));
  }
  if (PAGES[url]) sendFile(res, PAGES[url]);
  else { res.writeHead(404); res.end("Not found"); }
});
const wss = new WebSocketServer({ server, path: "/ws", maxPayload: 2048 });

let queue = [];
const reports = new Map(), bans = new Map();

// ---- Optional phone alert (ntfy.sh): set NTFY_TOPIC to a long secret name and subscribe to it in the ntfy app ----
const NTFY_TOPIC = process.env.NTFY_TOPIC;
const SITE_URL = process.env.SITE_URL || "https://hello-stranger-chat-with-strangers.onrender.com";
const DISCORD_WEBHOOK = process.env.DISCORD_WEBHOOK, NTFY_TOKEN = process.env.NTFY_TOKEN;
let lastPing = 0;
function notify(text) {                          // sends to ntfy and/or Discord, whichever is configured
  const jobs = [];
  if (NTFY_TOPIC) {
    const h = { Title: "Hello Stranger", Click: SITE_URL }; if (NTFY_TOKEN) h.Authorization = "Bearer " + NTFY_TOKEN;
    jobs.push(fetch("https://ntfy.sh/" + encodeURIComponent(NTFY_TOPIC), { method: "POST", body: text, headers: h }).then(r => "ntfy " + r.status).catch(e => "ntfy failed: " + e.message));
  }
  if (DISCORD_WEBHOOK) {
    jobs.push(fetch(DISCORD_WEBHOOK, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ content: text + " " + SITE_URL }) }).then(r => "discord " + r.status).catch(e => "discord failed: " + e.message));
  }
  return Promise.all(jobs);
}
function ping(text) {
  if (Date.now() - lastPing < 10 * 60 * 1000) return;   // at most one alert per 10 minutes
  lastPing = Date.now();
  notify(text).then(r => console.log("alert:", r.join(", ")));
}
let lastTest = 0;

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

// ---- Online list: only people who opted in. Nobody can be messaged directly; they must accept an invite. ----
const available = c => c.readyState === 1 && c.joined && c.visible && !c.partner && !c.token;
const findById = id => { for (const c of wss.clients) if (c.id === id) return c; return null; };
function directory(ws, q) {
  q = q.toLowerCase(); const out = [];
  for (const c of wss.clients) {
    if (c === ws || !available(c) || c.blocked.has(ws.id)) continue;
    if (q && !c.name.toLowerCase().includes(q)) continue;
    const shared = c.interests.filter(x => ws.interests.includes(x)).length;
    out.push({ id: c.id, name: c.name, gender: c.gender, interests: c.interests.slice(0, 4), shared });
  }
  return out.sort((a, b) => b.shared - a.shared).slice(0, 50);
}
function invite(ws, id) {
  const t = findById(id), now = Date.now();
  ws.invStamps = ws.invStamps.filter(x => now - x < 60000);
  if (ws.partner || ws.token || !t || t === ws || !available(t) || t.blocked.has(ws.id)) return send(ws, { t: "invite_failed" });
  if (ws.invStamps.length >= 5) return send(ws, { t: "info", text: "Too many invites. Try again in a minute." });
  ws.invStamps.push(now); t.invites.set(ws.id, now + 60000);
  send(t, { t: "invited", id: ws.id, name: ws.name, gender: ws.gender });
}
function acceptInvite(ws, id) {
  const s = findById(id), exp = ws.invites.get(id); ws.invites.delete(id);
  if (!s || !exp || exp < Date.now() || s.partner || s.token || !s.joined || ws.partner || ws.token) return send(ws, { t: "invite_failed" });
  queue = queue.filter(x => x !== ws && x !== s);
  s.invites.clear(); ws.invites.clear(); ws.wantLock = s.wantLock = false;
  ws.partner = s; s.partner = ws; chatsToday++; online();
  const shared = ws.interests.filter(x => s.interests.includes(x));
  send(ws, { t: "matched", name: s.name, gender: s.gender, shared, pid: s.pid }); send(s, { t: "matched", name: ws.name, gender: ws.gender, shared, pid: ws.pid });
}
function declineInvite(ws, id) {
  ws.invites.delete(id); ws.blocked.add(id);          // declined people can't invite you again this session
  const s = findById(id); if (s) send(s, { t: "invite_declined" });
}

// ---- History: each device has a secret id; others only ever see a hash of it (pid). "Chat again" requests go through pid. ----
const byPid = new Map(), inbox = new Map(), blocks = new Map();
const REQ_TTL = 24 * 3600 * 1000;
const blocksOf = pid => { let b = blocks.get(pid); if (!b) { b = new Set(); blocks.set(pid, b); } return b; };
function deliver(ws) {
  if (!ws.pid) return;
  const list = (inbox.get(ws.pid) || []).filter(r => r.exp > Date.now());
  inbox.set(ws.pid, list);
  if (list.length) send(ws, { t: "requests", list: list.map(r => ({ pid: r.pid, name: r.name, gender: r.gender })) });
}
function again(ws, pid) {
  const now = Date.now();
  ws.invStamps = ws.invStamps.filter(x => now - x < 60000);
  if (!ws.pid || !ws.joined || ws.partner || ws.token || pid === ws.pid || blocksOf(pid).has(ws.pid)) return send(ws, { t: "again_failed" });
  if (ws.invStamps.length >= 5) return send(ws, { t: "info", text: "Too many requests. Try again in a minute." });
  ws.invStamps.push(now);
  const t = byPid.get(pid);
  if (t && available(t) && !t.blocked.has(ws.id)) {              // they're online and free: show the normal invite banner
    t.invites.set(ws.id, now + 60000);
    send(t, { t: "invited", id: ws.id, name: ws.name, gender: ws.gender });
    return send(ws, { t: "again_sent", live: true });
  }
  const list = (inbox.get(pid) || []).filter(r => r.pid !== ws.pid && r.exp > now);
  list.push({ pid: ws.pid, name: ws.name, gender: ws.gender, exp: now + REQ_TTL });
  inbox.set(pid, list.slice(-20));
  send(ws, { t: "again_sent" });
}
function againAccept(ws, pid) {
  const list = inbox.get(ws.pid) || [], i = list.findIndex(r => r.pid === pid);
  if (i < 0) return send(ws, { t: "again_failed" });
  const s = byPid.get(pid);
  if (!s || s.readyState !== 1 || !s.joined || s.partner || s.token || ws.partner || ws.token) return send(ws, { t: "again_offline" });
  list.splice(i, 1);
  queue = queue.filter(x => x !== ws && x !== s); ws.invites.clear(); s.invites.clear(); ws.wantLock = s.wantLock = false;
  ws.partner = s; s.partner = ws; chatsToday++; online();
  send(ws, { t: "matched", name: s.name, gender: s.gender, shared: [], pid: s.pid });
  send(s, { t: "matched", name: ws.name, gender: ws.gender, shared: [], pid: ws.pid });
}
setInterval(() => { const n = Date.now(); for (const [k, v] of inbox) { const f = v.filter(r => r.exp > n); if (f.length) inbox.set(k, f); else inbox.delete(k); } }, 600000);

function enqueue(ws) {
  unpair(ws, true);
  ws.wantLock = false;
  let best = -1, bi = -1;
  queue.forEach((o, i) => {
    const s = o.interests.filter(x => ws.interests.includes(x)).length;
    if (s > best) { best = s; bi = i; }
  });
  if (bi < 0) { queue.push(ws); ping("Someone is waiting to chat. Open the site to get matched with them."); return send(ws, { t: "waiting" }); }
  const p = queue.splice(bi, 1)[0];
  ws.partner = p; p.partner = ws;
  ws.invites.clear(); p.invites.clear();
  chatsToday++; online();
  const shared = ws.interests.filter(x => p.interests.includes(x));
  send(ws, { t: "matched", name: p.name, gender: p.gender, shared, pid: p.pid });
  send(p,  { t: "matched", name: ws.name, gender: ws.gender, shared, pid: ws.pid });
}

wss.on("connection", (ws, req) => {
  ws.ip = (req.headers["x-forwarded-for"] || req.socket.remoteAddress || "").split(",")[0].trim();
  if ((bans.get(ws.ip) || 0) > Date.now()) { send(ws, { t: "banned" }); return ws.close(); }
  ws.partner = null; ws.joined = false; ws.interests = []; ws.stamps = []; ws.alive = true;
  ws.id = crypto.randomBytes(6).toString("hex"); ws.visible = false; ws.invites = new Map(); ws.blocked = new Set(); ws.invStamps = [];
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
      if (/^[a-f0-9]{16,64}$/.test(String(m.sid || ""))) {
        ws.pid = crypto.createHash("sha256").update(String(m.sid)).digest("hex").slice(0, 16); byPid.set(ws.pid, ws);
        (Array.isArray(m.blocked) ? m.blocked : []).slice(0, 200).forEach(b => { if (/^[a-f0-9]{16}$/.test(String(b))) blocksOf(ws.pid).add(String(b)); });
      }
      ws.visible = !!m.visible; ws.joined = true;
      if (m.mode === "browse") { send(ws, { t: "browse_ready" }); if (ws.visible) ping("Someone is browsing the online list."); } else enqueue(ws);
      deliver(ws);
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
    else if (m.t === "leave") { if (ws.token) dissolve(ws.token, ws); else unpair(ws, true); ws.joined = false; ws.invites.clear(); }
    else if (m.t === "random") { if (!ws.partner && !ws.token) enqueue(ws); }
    else if (m.t === "list") send(ws, { t: "list", users: directory(ws, clean(m.q, 16)) });
    else if (m.t === "invite") invite(ws, String(m.id || ""));
    else if (m.t === "invite_accept") acceptInvite(ws, String(m.id || ""));
    else if (m.t === "invite_decline") declineInvite(ws, String(m.id || ""));
    else if (m.t === "again") again(ws, String(m.pid || ""));
    else if (m.t === "again_accept" && ws.pid) againAccept(ws, String(m.pid || ""));
    else if (m.t === "again_decline" && ws.pid) inbox.set(ws.pid, (inbox.get(ws.pid) || []).filter(x => x.pid !== String(m.pid || "")));
    else if (m.t === "block" && ws.pid) { const b = String(m.pid || "").slice(0, 16); blocksOf(ws.pid).add(b); inbox.set(ws.pid, (inbox.get(ws.pid) || []).filter(x => x.pid !== b)); }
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
    if (ws.pid && byPid.get(ws.pid) === ws) byPid.delete(ws.pid);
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
