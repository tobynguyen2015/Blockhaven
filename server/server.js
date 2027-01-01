// Blockhaven multiplayer relay. Players in the same room share their state through this server.
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 10000;
const MAX_MSG = 64 * 1024;      // biggest single message
const MAX_PEERS = 30;           // players per room
const rooms = new Map();        // room -> Map(peer -> { ws, state })

// --- leaderboards (kept in memory; players' games re-send the last board they saw, so it survives restarts) ---
const LB_KEYS = ['cash', 'goals', 'tds', 'pts'];
const lb = {}; for (const k of LB_KEYS) lb[k] = new Map(); // name -> value
function lbAdd(name, k, v) {
  name = String(name || '').replace(/[<>]/g, '').trim().slice(0, 14); v = Math.floor(Number(v));
  if (!name || !LB_KEYS.includes(k) || !isFinite(v) || v <= 0 || v > 1e9) return;
  const m = lb[k]; if (!m.has(name) || m.get(name) < v) m.set(name, v);
  if (m.size > 300) { const low = [...m.entries()].sort((a, b) => a[1] - b[1]).slice(0, m.size - 300); for (const [n] of low) m.delete(n); }
}
function lbTop() { const o = {}; for (const k of LB_KEYS) o[k] = [...lb[k].entries()].sort((a, b) => b[1] - a[1]).slice(0, 20).map(([n, v]) => ({ n, v })); return o; }
function send200(res, obj) { res.writeHead(200, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': 'Content-Type' }); res.end(JSON.stringify(obj)); }

const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (req.method === 'OPTIONS') { res.writeHead(204, { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': 'Content-Type', 'Access-Control-Allow-Methods': 'GET, POST' }); return res.end(); }
  // public rooms: only rooms where someone switched on "list my room"
  if (url === '/rooms') {
    const out = [];
    for (const [code, R] of rooms) {
      let pub = null;
      for (const o of R.values()) if (o.state.pub === '1') { pub = o; break; }
      if (!pub) continue;
      let host = ''; try { host = JSON.parse(o2s(pub.state.pubn)); } catch { host = ''; }
      out.push({ code, n: R.size, host: String(host || '').slice(0, 14) });
    }
    return send200(res, { rooms: out.sort((a, b) => b.n - a.n).slice(0, 40) });
  }
  if (url === '/lb' && req.method === 'GET') return send200(res, lbTop());
  if (url === '/lb' && req.method === 'POST') {
    let body = '';
    req.on('data', c => { body += c; if (body.length > 20000) req.destroy(); });
    req.on('end', () => {
      try { const m = JSON.parse(body);
        if (m && m.me) for (const k of LB_KEYS) lbAdd(m.me.n, k, m.me[k]);
        if (m && m.seed) for (const k of LB_KEYS) if (Array.isArray(m.seed[k])) for (const e of m.seed[k].slice(0, 20)) if (e) lbAdd(e.n, k, e.v);
      } catch {}
      send200(res, lbTop());
    });
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/plain', 'Access-Control-Allow-Origin': '*' });
  res.end('Blockhaven server is awake. Rooms: ' + rooms.size);
});
function o2s(v) { return typeof v === 'string' ? v : JSON.stringify(v || ''); }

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
