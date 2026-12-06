// 숲 술래잡기 - 멀티플레이어 서버
// 실행: npm install && npm start  →  http://localhost:3000
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 5;
const MAP = 2400;            // 맵 크기 (정사각형)
const TAG_DIST = 36;         // 술래가 잡을 수 있는 거리
const IMMUNE_MS = 2000;      // 잡힌 직후 무적 시간
const ROUND_MS = 120000;     // 한 판 시간 (2분)
const TICK_MS = 33;          // 약 30Hz 브로드캐스트

const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url.startsWith('/?')) {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    fs.createReadStream(path.join(__dirname, 'index.html')).pipe(res);
  } else {
    res.writeHead(404);
    res.end('Not found');
  }
});

const wss = new WebSocketServer({ server });
const rooms = new Map();
let nextId = 1;

const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ';
function makeCode() {
  let code;
  do {
    code = Array.from({ length: 4 }, () => CODE_CHARS[Math.floor(Math.random() * CODE_CHARS.length)]).join('');
  } while (rooms.has(code));
  return code;
}

function send(ws, obj) {
  if (ws.readyState === 1) ws.send(JSON.stringify(obj));
}
function broadcast(room, obj) {
  const data = JSON.stringify(obj);
  for (const p of room.players.values()) if (p.ws.readyState === 1) p.ws.send(data);
}

function lobbyInfo(room) {
  return {
    t: 'lobby',
    code: room.code,
    playing: room.playing,
    players: [...room.players.values()].map(p => ({ id: p.id, name: p.name, host: p.id === room.hostId })),
  };
}

function removePlayer(ws) {
  const room = ws.room;
  if (!room) return;
  room.players.delete(ws.pid);
  ws.room = null;
  if (room.players.size === 0) {
    clearInterval(room.timer);
    rooms.delete(room.code);
    return;
  }
  if (room.hostId === ws.pid) room.hostId = room.players.keys().next().value;
  if (room.playing) {
    if (room.taggerId === ws.pid) {
      // 술래가 나가면 다른 사람이 술래
      const ids = [...room.players.keys()];
      room.taggerId = ids[Math.floor(Math.random() * ids.length)];
      room.immuneUntil = Date.now() + IMMUNE_MS;
    }
    if (room.players.size < 2) endGame(room);
  }
  broadcast(room, lobbyInfo(room));
}

function startGame(room) {
  const ids = [...room.players.keys()];
  room.playing = true;
  room.seed = Math.floor(Math.random() * 1e9);
  room.taggerId = ids[Math.floor(Math.random() * ids.length)];
  room.immuneUntil = Date.now() + IMMUNE_MS;
  room.endsAt = Date.now() + ROUND_MS;
  room.lastTick = Date.now();
  const cx = MAP / 2, cy = MAP / 2;
  ids.forEach((id, i) => {
    const p = room.players.get(id);
    const a = (i / ids.length) * Math.PI * 2;
    p.x = cx + Math.cos(a) * 320;
    p.y = cy + Math.sin(a) * 320;
    p.its = 0; // 술래였던 누적 시간(ms)
  });
  broadcast(room, {
    t: 'start',
    seed: room.seed,
    map: MAP,
    spawns: ids.map(id => ({ id, x: room.players.get(id).x, y: room.players.get(id).y })),
  });
  clearInterval(room.timer);
  room.timer = setInterval(() => tick(room), TICK_MS);
}

function endGame(room) {
  room.playing = false;
  clearInterval(room.timer);
  const results = [...room.players.values()]
    .map(p => ({ id: p.id, name: p.name, its: Math.round((p.its || 0) / 100) / 10 }))
    .sort((a, b) => a.its - b.its); // 술래 시간이 짧을수록 승리
  broadcast(room, { t: 'end', results });
  broadcast(room, lobbyInfo(room));
}

function tick(room) {
  const now = Date.now();
  const dt = now - room.lastTick;
  room.lastTick = now;

  const tagger = room.players.get(room.taggerId);
  if (tagger) tagger.its += dt;

  // 술래 판정
  if (tagger && now >= room.immuneUntil) {
    for (const p of room.players.values()) {
      if (p.id === tagger.id) continue;
      const d = Math.hypot(p.x - tagger.x, p.y - tagger.y);
      if (d < TAG_DIST) {
        room.taggerId = p.id;
        room.immuneUntil = now + IMMUNE_MS;
        broadcast(room, { t: 'tag', from: tagger.id, to: p.id });
        break;
      }
    }
  }

  if (now >= room.endsAt) return endGame(room);

  broadcast(room, {
    t: 's',
    tg: room.taggerId,
    im: Math.max(0, room.immuneUntil - now),
    left: room.endsAt - now,
    p: [...room.players.values()].map(p => [p.id, Math.round(p.x), Math.round(p.y), Math.round(p.its / 100) / 10]),
  });
}

wss.on('connection', ws => {
  ws.pid = nextId++;
  ws.room = null;

  ws.on('message', raw => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }

    if (m.t === 'create' || m.t === 'join') {
      if (ws.room) return;
      const name = String(m.name || '').trim().slice(0, 10) || '플레이어' + ws.pid;
      let room;
      if (m.t === 'create') {
        room = { code: makeCode(), players: new Map(), hostId: ws.pid, playing: false };
        rooms.set(room.code, room);
      } else {
        const code = String(m.code || '').trim().toUpperCase();
        room = rooms.get(code);
        if (!room) return send(ws, { t: 'error', msg: '해당 코드의 방이 없어요.' });
        if (room.playing) return send(ws, { t: 'error', msg: '이미 게임이 진행 중이에요.' });
        if (room.players.size >= MAX_PLAYERS) return send(ws, { t: 'error', msg: `방이 가득 찼어요. (최대 ${MAX_PLAYERS}명)` });
      }
      room.players.set(ws.pid, { id: ws.pid, name, ws, x: MAP / 2, y: MAP / 2, its: 0 });
      ws.room = room;
      send(ws, { t: 'joined', id: ws.pid, code: room.code });
      broadcast(room, lobbyInfo(room));
      return;
    }

    const room = ws.room;
    if (!room) return;

    if (m.t === 'start') {
      if (room.hostId !== ws.pid || room.playing) return;
      if (room.players.size < 2) return send(ws, { t: 'error', msg: '최소 2명이 필요해요.' });
      startGame(room);
    } else if (m.t === 'pos' && room.playing) {
      const p = room.players.get(ws.pid);
      if (!p) return;
      const x = Number(m.x), y = Number(m.y);
      if (!Number.isFinite(x) || !Number.isFinite(y)) return;
      p.x = Math.max(0, Math.min(MAP, x));
      p.y = Math.max(0, Math.min(MAP, y));
    }
  });

  ws.on('close', () => removePlayer(ws));
});

server.listen(PORT, () => console.log(`술래잡기 서버 실행 중: http://localhost:${PORT}`));
