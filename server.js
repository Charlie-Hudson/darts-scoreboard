// Darts scoreboard: serves the app and syncs each game between players over WebSockets.
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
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
    if (!m.s || typeof m.s !== 'object') { res.writeHead(400); return res.end(); }
    setState(r, m.s);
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
