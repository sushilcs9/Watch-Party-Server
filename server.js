const WebSocket = require('ws');
const http = require('http');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('Watch Party signaling server is running.\n');
});

const wss = new WebSocket.Server({ server });
const rooms = new Map();

function getRoom(roomId) {
  if (!rooms.has(roomId)) rooms.set(roomId, new Map());
  return rooms.get(roomId);
}

function send(ws, msg) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(msg));
}

function broadcast(roomId, msg, exceptId = null) {
  const room = rooms.get(roomId);
  if (!room) return;
  for (const [id, client] of room) {
    if (id !== exceptId) send(client.ws, msg);
  }
}

wss.on('connection', (ws) => {
  const clientId = crypto.randomUUID();
  let currentRoom = null;
  let displayName = 'Friend';
  console.log(`[connect] new client ${clientId}`);

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }

    switch (msg.type) {
      case 'join': {
        currentRoom = String(msg.room || '').trim();
        displayName = (msg.name || 'Friend').slice(0, 40);
        if (!currentRoom) return;

        const room = getRoom(currentRoom);
        const peers = Array.from(room.entries()).map(([id, c]) => ({ id, name: c.name }));
        room.set(clientId, { ws, name: displayName });

        console.log(`[join] "${displayName}" joined room "${currentRoom}" — existing peers in room: ${peers.length}`);

        send(ws, { type: 'joined', id: clientId, room: currentRoom, peers });
        broadcast(currentRoom, { type: 'peer-joined', id: clientId, name: displayName }, clientId);
        break;
      }
      case 'sync':
        if (!currentRoom) return;
        console.log(`[sync] ${displayName} -> ${msg.action} at ${msg.time}`);
        broadcast(currentRoom, { type: 'sync', action: msg.action, time: msg.time, ts: Date.now(), from: clientId }, clientId);
        break;
      case 'rtc-signal': {
        if (!currentRoom) return;
        const room = rooms.get(currentRoom);
        const target = room && room.get(msg.target);
        if (target) send(target.ws, { type: 'rtc-signal', from: clientId, data: msg.data });
        break;
      }
      case 'chat':
        if (!currentRoom) return;
        broadcast(currentRoom, { type: 'chat', from: clientId, name: displayName, text: String(msg.text || '').slice(0, 500) }, clientId);
        break;
      case 'ping':
        break;
    }
  });

  ws.on('close', () => {
    console.log(`[disconnect] "${displayName}" left room "${currentRoom}"`);
    if (currentRoom && rooms.has(currentRoom)) {
      const room = rooms.get(currentRoom);
      room.delete(clientId);
      broadcast(currentRoom, { type: 'peer-left', id: clientId });
      if (room.size === 0) rooms.delete(currentRoom);
    }
  });
});

server.listen(PORT, () => {
  console.log(`Watch Party signaling server listening on port ${PORT}`);
});