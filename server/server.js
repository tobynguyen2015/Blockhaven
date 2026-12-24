// Blockhaven multiplayer relay. Players in the same room share their state through this server.
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 10000;
const MAX_MSG = 64 * 1024;      // biggest single message
const MAX_PEERS = 30;           // players per room
const rooms = new Map();        // room -> Map(peer -> { ws, state })

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain', 'Access-Control-Allow-Origin': '*' });
  res.end('Blockhaven server is awake. Rooms: ' + rooms.size);
});

const wss = new WebSocketServer({ server, maxPayload: MAX_MSG });

function send(ws, obj) { if (ws.readyState === 1) ws.send(JSON.stringify(obj)); }

wss.on('connection', ws => {
  let room = null, peer = null;
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.t === 'join' && !room) {
      const r = String(m.room || '').toLowerCase().replace(/[^a-z0-9-]/g, '').slice(0, 24);
      const p = String(m.peer || '').replace(/[^a-z0-9]/g, '').slice(0, 16);
      if (!r || !p) return;
      if (!rooms.has(r)) rooms.set(r, new Map());
      const R = rooms.get(r);
      if (R.size >= MAX_PEERS) { send(ws, { t: 'full' }); ws.close(); return; }
      room = r; peer = p;
      const snap = {};
      for (const [id, o] of R) snap[id] = o.state;
      R.set(peer, { ws, state: {} });
      send(ws, { t: 's', peers: snap });
      return;
    }
    if (!room) return;
    const R = rooms.get(room); const me = R && R.get(peer);
    if (!me) return;
    if (m.t === 'p' && m.up && typeof m.up === 'object') {
      for (const k in m.up) {
        if (m.up[k] === null) delete me.state[k];
        else if (typeof m.up[k] === 'string' || typeof m.up[k] === 'number') me.state[k] = m.up[k];
      }
      const out = JSON.stringify({ t: 'p', peer, up: m.up });
      for (const [id, o] of R) if (id !== peer && o.ws.readyState === 1) o.ws.send(out);
    }
  });

  ws.on('close', () => {
    if (!room) return;
    const R = rooms.get(room);
    if (!R) return;
    if (R.get(peer) && R.get(peer).ws === ws) {
      R.delete(peer);
      const out = JSON.stringify({ t: 'x', peer });
      for (const o of R.values()) if (o.ws.readyState === 1) o.ws.send(out);
    }
    if (R.size === 0) rooms.delete(room);
  });
});

// drop connections that silently died
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false; ws.ping();
  }
}, 20000);

server.listen(PORT, () => console.log('Blockhaven server on port ' + PORT));
