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

// room code -> { s: game state, clients: Set<WebSocket>, t: last activity }
const rooms = new Map();
const ROOM_RE = /^[A-Z0-9]{4,8}$/;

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
      if (!rooms.has(m.room)) rooms.set(m.room, { s: null, clients: new Set(), t: Date.now() });
      room = rooms.get(m.room);
      room.clients.add(ws);
      room.t = Date.now();
      ws.send(JSON.stringify({ t: 'state', s: room.s, n: room.clients.size }));
      broadcast(room, { t: 'peers', n: room.clients.size }, ws);
    } else if (m.t === 'set' && room && m.s && typeof m.s === 'object') {
      room.s = m.s;
      room.t = Date.now();
      broadcast(room, { t: 'state', s: room.s, n: room.clients.size }, ws);
    }
  });
  ws.on('close', () => {
    if (!room) return;
    room.clients.delete(ws);
    broadcast(room, { t: 'peers', n: room.clients.size });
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
  for (const [k, r] of rooms) if (!r.clients.size && r.t < old) rooms.delete(k);
}, 30000);

server.listen(PORT, () => console.log('Darts scoreboard on port ' + PORT));
