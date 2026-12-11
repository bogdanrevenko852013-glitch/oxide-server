'use strict';

// OXIDE multiplayer WebSocket server + WebRTC voice signaling.
// Node.js 18+; install with: npm install
// Start with: npm start

const http = require('node:http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT || 8080);
const HOST = process.env.HOST || '0.0.0.0';
const MAX_PLAYERS = Math.max(2, Math.min(32, Number(process.env.MAX_PLAYERS || 12)));
const MAX_MESSAGE = 64 * 1024;
const rooms = new Map(); // roomId -> Map(peerId -> { ws, state })

const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/health') {
    const body = JSON.stringify({
      name: 'OXIDE WebSocket Server',
      status: 'online',
      rooms: rooms.size,
      players: [...rooms.values()].reduce((n, room) => n + room.size, 0),
      maxPlayersPerRoom: MAX_PLAYERS
    });
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
    return res.end(body);
  }
  res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
  res.end('Not found');
});

const wss = new WebSocketServer({ server, maxPayload: MAX_MESSAGE, perMessageDeflate: false });

function send(ws, data) {
  if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data));
}
function safeId(value, max = 32) {
  return String(value ?? '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, max);
}
function fail(ws, message) {
  send(ws, { type: 'error', message });
}
function leave(ws) {
  if (!ws.roomId || !ws.peerId) return;
  const room = rooms.get(ws.roomId);
  if (room) {
    room.delete(ws.peerId);
    for (const peer of room.values()) send(peer.ws, { type: 'peer-left', peerId: ws.peerId });
    if (room.size === 0) rooms.delete(ws.roomId);
  }
  ws.roomId = null;
  ws.peerId = null;
}
function broadcast(room, exceptId, data) {
  for (const [id, peer] of room) if (id !== exceptId) send(peer.ws, data);
}

wss.on('connection', (ws) => {
  ws.roomId = null;
  ws.peerId = null;
  ws.isAlive = true;
  ws.lastPlayerUpdate = 0;
  ws.on('pong', () => { ws.isAlive = true; });

  send(ws, { type: 'hello', server: 'OXIDE', maxPlayersPerRoom: MAX_PLAYERS });

  ws.on('message', (buffer) => {
    let msg;
    try { msg = JSON.parse(buffer.toString()); }
    catch { return fail(ws, 'Некорректный JSON'); }
    if (!msg || typeof msg.type !== 'string') return fail(ws, 'Неизвестный формат сообщения');

    if (msg.type === 'join') {
      const roomId = safeId(msg.room, 24);
      const peerId = safeId(msg.peerId, 24);
      if (!roomId || !peerId) return fail(ws, 'Укажи корректный код комнаты и ID игрока');
      leave(ws);
      let room = rooms.get(roomId);
      if (!room) { room = new Map(); rooms.set(roomId, room); }
      if (room.has(peerId)) return fail(ws, 'Такой ID игрока уже находится в комнате');
      if (room.size >= MAX_PLAYERS) {
        if (room.size === 0) rooms.delete(roomId);
        return fail(ws, `Комната заполнена (максимум ${MAX_PLAYERS} игроков)`);
      }
      const peers = [...room.entries()].map(([id, peer]) => ({ peerId: id, ...(peer.state || {}) }));
      ws.roomId = roomId;
      ws.peerId = peerId;
      room.set(peerId, { ws, state: { x: 0, z: 0, yaw: 0 } });
      send(ws, { type: 'peers', peers, room: roomId, count: room.size, maxPlayers: MAX_PLAYERS });
      broadcast(room, peerId, { type: 'peer-joined', peerId, count: room.size });
      return;
    }

    if (msg.type === 'ping') return send(ws, { type: 'pong', time: Date.now() });
    if (!ws.roomId || !ws.peerId) return fail(ws, 'Сначала войди в комнату');
    const room = rooms.get(ws.roomId);
    if (!room || !room.has(ws.peerId)) return fail(ws, 'Комната больше не существует');

    if (msg.type === 'player') {
      // Limit position packets to avoid flooding the server.
      const now = Date.now();
      if (now - ws.lastPlayerUpdate < 35) return;
      ws.lastPlayerUpdate = now;
      const x = Number(msg.x), z = Number(msg.z), yaw = Number(msg.yaw);
      if (![x, z, yaw].every(Number.isFinite) || Math.abs(x) > 100000 || Math.abs(z) > 100000 || Math.abs(yaw) > 1000) return;
      const state = { x, z, yaw };
      room.get(ws.peerId).state = state;
      broadcast(room, ws.peerId, { type: 'player', peerId: ws.peerId, ...state });
      return;
    }

    if (msg.type === 'signal') {
      const to = safeId(msg.to, 24);
      const target = room.get(to);
      if (!target || !msg.signal || typeof msg.signal !== 'object') return;
      // WebRTC offer/answer/ICE relay only; the server does not inspect media.
      send(target.ws, { type: 'signal', from: ws.peerId, signal: msg.signal });
      return;
    }

    if (msg.type === 'leave') {
      leave(ws);
      send(ws, { type: 'left' });
      return;
    }
    fail(ws, 'Неизвестный тип сообщения');
  });

  ws.on('close', () => leave(ws));
  ws.on('error', () => leave(ws));
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 25000);

server.listen(PORT, HOST, () => {
  console.log(`OXIDE WebSocket server listening on ${HOST}:${PORT}`);
  console.log(`Health check: http://localhost:${PORT}/health`);
});

function shutdown() {
  clearInterval(heartbeat);
  for (const ws of wss.clients) ws.close(1001, 'Server shutting down');
  wss.close(() => server.close(() => process.exit(0)));
  setTimeout(() => process.exit(1), 5000).unref();
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
