const express = require('express');
const http = require('http');
const cors = require('cors');
const crypto = require('crypto');
const { Server } = require('socket.io');

const PORT = Number(process.env.PORT || 3000);
const MAX_MESSAGES_PER_ROOM = 100;
const EMPTY_ROOM_TTL_MS = Number(process.env.EMPTY_ROOM_TTL_MINUTES || 60) * 60 * 1000;
const MAX_TEXT_LENGTH = 1000;

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: process.env.ALLOWED_ORIGINS ? process.env.ALLOWED_ORIGINS.split(',') : '*',
    methods: ['GET', 'POST'],
  },
  pingTimeout: 25000,
  pingInterval: 10000,
});

/**
 * Isolated in-memory rooms map:
 * roomCode -> {
 *   code: string,
 *   name: string,
 *   passcodeHash: string | null,
 *   hostSocketId: string | null,
 *   members: Map<socketId, { id: string, nickname: string, joinedAt: number }>,
 *   messages: Array<{ id, roomCode, type: 'user'|'system', senderId?, senderName?, text, ts }>,
 *   cleanupTimer: NodeJS.Timeout | null,
 *   createdAt: number,
 * }
 */
const rooms = new Map();

function hashPin(pin) {
  return crypto.createHash('sha256').update(String(pin)).digest('hex');
}

function makeRoomCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  for (let attempt = 0; attempt < 20; attempt++) {
    let code = '';
    const bytes = crypto.randomBytes(6);
    for (let i = 0; i < 6; i++) {
      code += chars[bytes[i] % chars.length];
    }
    if (!rooms.has(code)) return code;
  }
  return crypto.randomBytes(4).toString('hex').toUpperCase();
}

function cleanName(raw, fallback) {
  const v = String(raw || '').trim().replace(/\s+/g, ' ').slice(0, 30);
  return v || fallback;
}

function serializeMembers(room) {
  return Array.from(room.members.values()).map((m) => ({
    id: m.id,
    nickname: m.nickname,
    joinedAt: m.joinedAt,
  }));
}

function pushMessage(room, msg) {
  room.messages.push(msg);
  if (room.messages.length > MAX_MESSAGES_PER_ROOM) {
    room.messages.splice(0, room.messages.length - MAX_MESSAGES_PER_ROOM);
  }
}

function leaveCurrentRoom(socket, reasonText) {
  const code = socket.data.roomCode;
  if (!code) return;

  const room = rooms.get(code);
  socket.leave(code);
  socket.data.roomCode = null;
  socket.data.nickname = null;

  if (!room) return;

  const member = room.members.get(socket.id);
  room.members.delete(socket.id);

  if (member) {
    const sysMsg = {
      id: crypto.randomUUID(),
      roomCode: code,
      type: 'system',
      text: `${member.nickname} ${reasonText || 'வெளியேறினார்'}`,
      ts: Date.now(),
    };
    pushMessage(room, sysMsg);
    io.to(code).emit('chat:message', sysMsg);
    io.to(code).emit('room:members', serializeMembers(room));
    io.to(code).emit('chat:typing', { socketId: socket.id, nickname: member.nickname, isTyping: false });
  }

  if (room.members.size === 0) {
    if (room.cleanupTimer) clearTimeout(room.cleanupTimer);
    room.cleanupTimer = setTimeout(() => {
      const check = rooms.get(code);
      if (check && check.members.size === 0) {
        rooms.delete(code);
      }
    }, EMPTY_ROOM_TTL_MS);
  }
}

// Health check endpoint (useful for Render / Railway / uptime monitoring)
app.get('/', (_req, res) => {
  res.json({
    ok: true,
    service: 'tamil-calendar-chat-server',
    activeRooms: rooms.size,
  });
});

app.get('/health', (_req, res) => {
  res.json({ ok: true, activeRooms: rooms.size, uptimeSec: Math.floor(process.uptime()) });
});

io.on('connection', (socket) => {
  socket.data.roomCode = null;
  socket.data.nickname = null;

  socket.on('room:create', (payload, ack) => {
    const reply = typeof ack === 'function' ? ack : () => {};
    try {
      leaveCurrentRoom(socket, 'அறையை விட்டு வெளியேறினார்');

      const nickname = cleanName(payload?.nickname, 'பயனர்');
      const roomName = cleanName(payload?.roomName, 'தனி அறை');
      const rawPin = String(payload?.passcode || '').trim();
      const passcodeHash = rawPin ? hashPin(rawPin) : null;
      const code = makeRoomCode();

      const room = {
        code,
        name: roomName,
        passcodeHash,
        hostSocketId: socket.id,
        members: new Map(),
        messages: [],
        cleanupTimer: null,
        createdAt: Date.now(),
      };

      const member = { id: socket.id, nickname, joinedAt: Date.now() };
      room.members.set(socket.id, member);
      rooms.set(code, room);

      socket.join(code);
      socket.data.roomCode = code;
      socket.data.nickname = nickname;

      const sysMsg = {
        id: crypto.randomUUID(),
        roomCode: code,
        type: 'system',
        text: `${nickname} அறையை உருவாக்கினார்`,
        ts: Date.now(),
      };
      pushMessage(room, sysMsg);

      reply({
        ok: true,
        roomCode: code,
        roomName: room.name,
        hasPasscode: Boolean(passcodeHash),
        selfId: socket.id,
        members: serializeMembers(room),
        messages: room.messages,
      });
    } catch (err) {
      reply({ ok: false, error: 'அறை உருவாக்க முடியவில்லை' });
    }
  });

  socket.on('room:join', (payload, ack) => {
    const reply = typeof ack === 'function' ? ack : () => {};
    try {
      const code = String(payload?.roomCode || '').trim().toUpperCase();
      if (!code || code.length < 4) {
        reply({ ok: false, error: 'சரியான அறை எண்ணை உள்ளிடவும்' });
        return;
      }

      const room = rooms.get(code);
      if (!room) {
        reply({ ok: false, error: 'இந்த அறை காணப்படவில்லை' });
        return;
      }

      if (room.passcodeHash) {
        const rawPin = String(payload?.passcode || '').trim();
        if (!rawPin || hashPin(rawPin) !== room.passcodeHash) {
          reply({ ok: false, error: 'தவறான அறை கடவுச்சொல் (PIN)' });
          return;
        }
      }

      leaveCurrentRoom(socket, 'அறையை விட்டு வெளியேறினார்');

      if (room.cleanupTimer) {
        clearTimeout(room.cleanupTimer);
        room.cleanupTimer = null;
      }

      const nickname = cleanName(payload?.nickname, 'பயனர்');
      const member = { id: socket.id, nickname, joinedAt: Date.now() };
      room.members.set(socket.id, member);

      socket.join(code);
      socket.data.roomCode = code;
      socket.data.nickname = nickname;

      const sysMsg = {
        id: crypto.randomUUID(),
        roomCode: code,
        type: 'system',
        text: `${nickname} இணைந்தார்`,
        ts: Date.now(),
      };
      pushMessage(room, sysMsg);

      // Broadcast strictly to THIS room only
      socket.to(code).emit('chat:message', sysMsg);
      io.to(code).emit('room:members', serializeMembers(room));

      reply({
        ok: true,
        roomCode: code,
        roomName: room.name,
        hasPasscode: Boolean(room.passcodeHash),
        selfId: socket.id,
        members: serializeMembers(room),
        messages: room.messages,
      });
    } catch (err) {
      reply({ ok: false, error: 'அறையில் இணைய முடியவில்லை' });
    }
  });

  socket.on('chat:send', (payload, ack) => {
    const reply = typeof ack === 'function' ? ack : () => {};
    const code = socket.data.roomCode;
    if (!code) {
      reply({ ok: false, error: 'நீங்கள் எந்த அறையிலும் இல்லை' });
      return;
    }

    const room = rooms.get(code);
    if (!room || !room.members.has(socket.id)) {
      reply({ ok: false, error: 'அறை இணைப்பு துண்டிக்கப்பட்டது' });
      return;
    }

    const text = String(payload?.text || '').trim().slice(0, MAX_TEXT_LENGTH);
    if (!text) {
      reply({ ok: false, error: 'வெற்று செய்தி அனுப்ப முடியாது' });
      return;
    }

    const msg = {
      id: crypto.randomUUID(),
      roomCode: code,
      type: 'user',
      senderId: socket.id,
      senderName: socket.data.nickname || 'பயனர்',
      text,
      ts: Date.now(),
    };

    pushMessage(room, msg);
    // Strict room isolation: ONLY sockets inside `code` receive this event
    io.to(code).emit('chat:message', msg);
    io.to(code).emit('chat:typing', { socketId: socket.id, nickname: msg.senderName, isTyping: false });
    reply({ ok: true, id: msg.id });
  });

  socket.on('chat:typing', (payload) => {
    const code = socket.data.roomCode;
    if (!code) return;
    socket.to(code).emit('chat:typing', {
      socketId: socket.id,
      nickname: socket.data.nickname || 'பயனர்',
      isTyping: Boolean(payload?.isTyping),
    });
  });

  socket.on('room:leave', (ack) => {
    leaveCurrentRoom(socket, 'வெளியேறினார்');
    if (typeof ack === 'function') ack({ ok: true });
  });

  socket.on('disconnect', () => {
    leaveCurrentRoom(socket, 'இணைப்பு துண்டிக்கப்பட்டது');
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`tamil-calendar-chat-server listening on http://0.0.0.0:${PORT}`);
});
