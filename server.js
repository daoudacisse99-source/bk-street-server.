'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT || 3000);
const HOST = '0.0.0.0';
const MAX_PLAYERS = 20;
const rooms = new Map();
let nextId = 1000;

const server = http.createServer((req, res) => {
  if (req.url === '/health') { res.writeHead(200, {'content-type':'text/plain','access-control-allow-origin':'*'}); return res.end('BK STREET online'); }
  if (req.url === '/status') { const players=[...rooms.values()].reduce((n,r)=>n+r.players.size,0); res.writeHead(200, {'content-type':'application/json; charset=utf-8','access-control-allow-origin':'*','cache-control':'no-store'}); return res.end(JSON.stringify({online:true,players,rooms:rooms.size,maxPlayersPerRoom:MAX_PLAYERS,uptime:process.uptime()})); }
  if (req.url === '/' || req.url.startsWith('/index.html')) {
    res.writeHead(200, {'content-type':'text/html; charset=utf-8', 'cache-control':'no-cache'});
    return fs.createReadStream(path.join(__dirname, 'index.html')).pipe(res);
  }
  res.writeHead(404, {'content-type':'text/plain'}); res.end('Not found');
});
const wss = new WebSocketServer({ server, maxPayload: 16 * 1024 });

function send(ws, data) { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data)); }
function broadcast(room, data, except) { for (const p of room.players.values()) if (p.ws !== except) send(p.ws, data); }
function roster(room) {
  const p = [...room.players.values()].map(x => ({ i:x.id, n:x.name }));
  broadcast(room, { t:'roster', p, h:room.hostId });
}
function cleanName(v) { return String(v || 'Joueur').replace(/[<>\r\n]/g,'').trim().slice(0,12) || 'Joueur'; }
function validRoom(v) { return /^\d{4}$/.test(String(v || '')); }
function detach(ws) {
  const room = ws.room, id = ws.playerId;
  if (!room || !room.players.has(id)) return;
  room.players.delete(id); ws.room = null; ws.playerId = null;
  if (room.players.size === 0) { rooms.delete(room.code); return; }
  if (room.hostId === id) {
    broadcast(room, {t:'closed'});
    for (const p of room.players.values()) { p.ws.room = null; p.ws.playerId = null; try { p.ws.close(); } catch {} }
    rooms.delete(room.code); return;
  }
  roster(room);
}

wss.on('connection', ws => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw.toString()); } catch { return; }
    if (!m || typeof m.t !== 'string') return;

    if (m.t === 'create' || m.t === 'join') {
      if (ws.room) return;
      const code = String(m.room || '');
      if (!validRoom(code)) return send(ws, {t:'err',m:'Code de salon invalide (4 chiffres).'});
      let room = rooms.get(code);
      if (m.t === 'create') {
        if (room) return send(ws, {t:'err',m:'Ce code de salon existe déjà. Réessayez.'});
        room = { code, hostId:null, players:new Map(), started:false };
        rooms.set(code, room);
      } else if (!room) return send(ws, {t:'err',m:'Salon introuvable. Vérifiez le code.'});
      if (room.players.size >= MAX_PLAYERS) return send(ws, {t:'err',m:'Salon complet (20 joueurs maximum).'});
      const id = nextId++;
      const player = { id, name:cleanName(m.n), ws };
      room.players.set(id, player);
      ws.room = room; ws.playerId = id;
      if (m.t === 'create') room.hostId = id;
      send(ws, {t:'ok', id, room:code, host:room.hostId === id});
      roster(room);
      return;
    }

    const room = ws.room;
    if (!room) return;
    const player = room.players.get(ws.playerId);
    if (!player) return;
    if (m.t === 'st') {
      if (player.id !== room.hostId) return;
      const mode = m.mode === 'team' ? 'team' : 'ffa';
      const time = [180,300,600].includes(Number(m.time)) ? Number(m.time) : 300;
      const tm = {};
      for (const id of room.players.keys()) tm[id] = Number(m.tm && m.tm[id]) === 1 ? 1 : 0;
      room.started = true;
      return broadcast(room, {t:'st', mode, time, tm});
    }
    if (m.t === 'p') {
      const nums = ['x','y','z','yw','h','c'];
      if (!nums.every(k => Number.isFinite(Number(m[k])))) return;
      return broadcast(room, {t:'p', f:player.id, x:clamp(m.x,-10000,10000), y:clamp(m.y,-100,1000), z:clamp(m.z,-10000,10000), yw:clamp(m.yw,-100,100), h:clamp(m.h,0,100), c:clamp(m.c,0,20)});
    }
    if (m.t === 's') {
      if (![m.a,m.b].every(a => Array.isArray(a) && a.length === 3 && a.every(Number.isFinite))) return;
      return broadcast(room, {t:'s',f:player.id,w:clamp(m.w,0,5),a:m.a.map(v=>clamp(v,-10000,10000)),b:m.b.map(v=>clamp(v,-10000,10000))}, ws);
    }
    if (m.t === 'h') {
      const to = Number(m.to), target = room.players.get(to);
      if (!target || to === player.id) return;
      return send(target.ws, {t:'h',f:player.id,to,d:clamp(m.d,0,100)});
    }
    if (m.t === 'x') {
      if (![m.x,m.y,m.z,m.r].every(Number.isFinite)) return;
      return broadcast(room, {t:'x',f:player.id,x:clamp(m.x,-10000,10000),y:clamp(m.y,-100,1000),z:clamp(m.z,-10000,10000),r:clamp(m.r,0,100)}, ws);
    }
    if (m.t === 'k') {
      const by = m.by == null ? null : Number(m.by), v = Number(m.v);
      if (v !== player.id || (by !== null && !room.players.has(by))) return;
      return broadcast(room, {t:'k',by,v});
    }
  });
  ws.on('close', () => detach(ws));
  ws.on('error', () => detach(ws));
});
function clamp(v,min,max) { v = Number(v); return Math.max(min, Math.min(max, Number.isFinite(v) ? v : min)); }
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) { if (!ws.isAlive) { ws.terminate(); continue; } ws.isAlive = false; ws.ping(); }
}, 30000);
wss.on('close', () => clearInterval(heartbeat));
server.listen(PORT, HOST, () => console.log(`BK STREET multiplayer listening on ${HOST}:${PORT}`));
