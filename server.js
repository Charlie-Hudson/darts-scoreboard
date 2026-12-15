// Darts scoreboard: serves the app and syncs each game between players over WebSockets.
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;

// Match records live in Postgres when DATABASE_URL is set (e.g. a free Neon database).
// Without it the app still works and records stay on each phone.
let pool = null, dbReady = null;
if (process.env.DATABASE_URL) {
  const { Pool } = require('pg');
  pool = new Pool({ connectionString: process.env.DATABASE_URL, max: 3, idleTimeoutMillis: 30000 });
  pool.on('error', e => console.error('db error', e.message));
}
function db() {
  if (!pool) return Promise.reject(new Error('no database'));
  if (!dbReady) dbReady = pool.query('CREATE TABLE IF NOT EXISTS matches (id text PRIMARY KEY, t bigint NOT NULL, data jsonb NOT NULL)')
    .catch(e => { dbReady = null; throw e; });
  return dbReady;
}
const int = (v, lo, hi) => Number.isInteger(v) && v >= lo && v <= hi;
function cleanMatch(m) {
  if (!m || typeof m !== 'object') return null;
  if (typeof m.id !== 'string' || !/^[a-z0-9]{4,40}$/.test(m.id)) return null;
  if (!int(m.t, 1.6e12, Date.now() + 864e5)) return null;
  if (!Array.isArray(m.n) || m.n.length !== 2 || !m.n.every(x => typeof x === 'string' && x.trim() && x.length <= 20)) return null;
  if (!(m.w === 0 || m.w === 1) || !['sets', 'legs'].includes(m.u) || ![301, 501, 701].includes(m.start)) return null;
  const pair = a => Array.isArray(a) && a.length === 2 && a.every(x => int(x, 0, 99));
  if (!pair(m.sc) || !pair(m.lg) || !Array.isArray(m.f) || m.f.length !== 2) return null;
  const f = m.f.map(x => x && int(x.pts, 0, 1e6) && int(x.vis, 0, 1e5) && int(x.t180, 0, 1e4) && int(x.ton, 0, 1e4) && int(x.hi, 0, 180)
    ? { pts: x.pts, vis: x.vis, t180: x.t180, ton: x.ton, hi: x.hi } : null);
  if (!f[0] || !f[1]) return null;
  return { id: m.id, t: m.t, n: m.n.map(x => x.trim()), w: m.w, u: m.u, sc: m.sc, lg: m.lg, start: m.start, f };
}
// POST {matches:[...]} saves any the server hasn't seen, then returns every saved match.
function matchesApi(req, res) {
  const reply = (code, o) => { res.writeHead(code, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(o)); };
  if (!pool) return reply(503, { off: true });
  let body = '';
  req.on('data', c => { body += c; if (body.length > 600 * 1024) req.destroy(); });
  req.on('end', async () => {
    try {
      await db();
      let incoming = [];
      if (req.method === 'POST') { try { incoming = (JSON.parse(body).matches || []).slice(0, 600); } catch { return reply(400, { error: 'bad json' }); } }
      const good = incoming.map(cleanMatch).filter(Boolean);
      for (const m of good) await pool.query('INSERT INTO matches (id, t, data) VALUES ($1, $2, $3) ON CONFLICT (id) DO NOTHING', [m.id, m.t, m]);
      const { rows } = await pool.query('SELECT data FROM matches ORDER BY t LIMIT 5000');
      reply(200, { matches: rows.map(r => r.data) });
    } catch (e) {
      console.error('records', e.message);
      reply(503, { error: 'database unavailable' });
    }
  });
}
const PUB = path.join(__dirname, 'public');
const TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.webmanifest': 'application/manifest+json',
  '.png': 'image/png',
};

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname === '/healthz') { res.writeHead(200); return res.end('ok'); }
  if (url.pathname === '/api/matches') return matchesApi(req, res);
  const api = url.pathname.match(/^\/api\/r\/([A-Z0-9]{4,8})$/);
  if (api) return roomApi(req, res, api[1], url.searchParams.get('id') || '');
  let file = url.pathname === '/' ? '/index.html' : url.pathname;
  file = path.normalize(file).replace(/^(\.\.[/\\])+/, '');
  const full = path.join(PUB, file);
  if (!full.startsWith(PUB)) { res.writeHead(403); return res.end(); }
  fs.readFile(full, (err, data) => {
    if (err) { res.writeHead(404); return res.end('Not found'); }
    const ext = path.extname(full);
    res.writeHead(200, {
      'Content-Type': TYPES[ext] || 'application/octet-stream',
      'Cache-Control': ext === '.png' ? 'public, max-age=604800' : 'no-cache',
    });
    res.end(data);
  });
});

// room code -> { s: game state, v: version, clients: Set<WebSocket>, pollers: Map<id, lastSeen>, t: last activity }
const rooms = new Map();
const ROOM_RE = /^[A-Z0-9]{4,8}$/;
function getRoom(code) {
  if (!rooms.has(code)) rooms.set(code, { s: null, v: 0, clients: new Set(), pollers: new Map(), t: Date.now() });
  const r = rooms.get(code); r.t = Date.now(); return r;
}
function peers(r) {
  const cut = Date.now() - 8000; let n = r.clients.size;
  for (const [id, ts] of r.pollers) { if (ts > cut) n++; else r.pollers.delete(id); }
  return n;
}
function setState(r, s, except) {
  r.s = s; r.v++;
  broadcast(r, { t: 'state', s: r.s, n: peers(r) }, except);
}
// Apply one setup change (a name, the game, who throws first...) to the latest state,
// so two phones editing different fields at the same moment don't overwrite each other.
function applyOp(r, op) {
  const s = r.s;
  if (!s || !s.setup || !op || typeof op !== 'object') return false;
  const st = s.setup;
  if (op.f === 'name' && (op.p === 0 || op.p === 1) && typeof op.v === 'string') st.names[op.p] = op.v.trim().slice(0, 20) || ('Player ' + (op.p + 1));
  else if (op.f === 'start' && [301, 501, 701].includes(op.v)) st.start = op.v;
  else if (op.f === 'first' && Number.isInteger(op.v) && op.v >= 1 && op.v <= 7) st.first = op.v;
  else if (op.f === 'opener' && (op.v === 0 || op.v === 1)) { st.opener = op.v; if (op.flip) s.flip = { w: op.v, t: Number.isFinite(op.t) ? op.t : Date.now() }; else delete s.flip; }
  else if (op.f === 'dbl' && typeof op.v === 'boolean') st.dbl = op.v;
  else if (op.f === 'sets' && Number.isInteger(op.v) && op.v >= 0 && op.v <= 5) st.sets = op.v;
  else return false;
  return true;
}
function doOp(r, op) { if (applyOp(r, op)) setState(r, r.s); }

// Plain HTTP fallback for networks that block WebSockets: phones poll GET and send POST.
function roomApi(req, res, code, id) {
  const r = getRoom(code);
  if (id && id.length <= 40) r.pollers.set(id, Date.now());
  const reply = o => { res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(o)); };
  if (req.method === 'GET') return reply({ s: r.s, v: r.v, n: peers(r) });
  if (req.method !== 'POST') { res.writeHead(405); return res.end(); }
  let body = '';
  req.on('data', c => { body += c; if (body.length > 200 * 1024) req.destroy(); });
  req.on('end', () => {
    let m; try { m = JSON.parse(body); } catch { res.writeHead(400); return res.end(); }
    if (m.op) doOp(r, m.op);
    else if (m.s && typeof m.s === 'object') setState(r, m.s);
    else { res.writeHead(400); return res.end(); }
    reply({ v: r.v, n: peers(r) });
  });
}

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 200 * 1024 });
wss.on('connection', ws => {
  let room = null;
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', raw => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (m.t === 'join' && typeof m.room === 'string' && ROOM_RE.test(m.room)) {
      if (room) room.clients.delete(ws);
      room = getRoom(m.room);
      room.clients.add(ws);
      ws.send(JSON.stringify({ t: 'state', s: room.s, n: peers(room) }));
      broadcast(room, { t: 'peers', n: peers(room) }, ws);
    } else if (m.t === 'set' && room && m.s && typeof m.s === 'object') {
      room.t = Date.now();
      setState(room, m.s, ws);
    } else if (m.t === 'op' && room) {
      room.t = Date.now();
      doOp(room, m.op);
    }
  });
  ws.on('close', () => {
    if (!room) return;
    room.clients.delete(ws);
    broadcast(room, { t: 'peers', n: peers(room) });
  });
});

function broadcast(room, msg, except) {
  const data = JSON.stringify(msg);
  for (const c of room.clients) if (c !== except && c.readyState === 1) c.send(data);
}

// Keep connections alive and forget games idle for 3 days.
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
  const old = Date.now() - 3 * 864e5;
  for (const [k, r] of rooms) if (!r.clients.size && !peers(r) && r.t < old) rooms.delete(k);
}, 30000);

server.listen(PORT, () => console.log('Darts scoreboard on port ' + PORT));
