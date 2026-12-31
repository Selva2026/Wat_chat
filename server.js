require('dotenv').config();

const express = require('express');
const http = require('http');
const cors = require('cors');
const crypto = require('crypto');
const mongoose = require('mongoose');
const { Server } = require('socket.io');

const PORT = Number(process.env.PORT || 3000);
const MONGODB_URI = process.env.MONGODB_URI;
const MAX_MESSAGES_PER_ROOM = Number(process.env.MAX_MESSAGES_PER_ROOM || 200);
const MAX_TEXT_LENGTH = 1000;

if (!MONGODB_URI) {
  console.error('Missing MONGODB_URI in environment variables (.env).');
  process.exit(1);
}

// ---- Mongoose Schemas (strictly isolated by roomCode) ----
const roomSchema = new mongoose.Schema(
  {
    code: { type: String, required: true, unique: true, uppercase: true, trim: true, index: true },
    name: { type: String, required: true, trim: true, maxlength: 30 },
    passcodeHash: { type: String, default: null },
    createdAt: { type: Date, default: Date.now },
    lastActiveAt: { type: Date, default: Date.now },
  },
  { versionKey: false },
);

const messageSchema = new mongoose.Schema(
  {
    id: { type: String, required: true, unique: true },
    roomCode: { type: String, required: true, uppercase: true, index: true },
    type: { type: String, enum: ['user', 'system'], required: true },
    senderId: { type: String, default: null },
    senderName: { type: String, default: null },
    text: { type: String, required: true, maxlength: MAX_TEXT_LENGTH },
    ts: { type: Number, required: true, index: true },
  },
  { versionKey: false },
);

messageSchema.index({ roomCode: 1, ts: 1 });

const Room = mongoose.model('Room', roomSchema);
const Message = mongoose.model('Message', messageSchema);

// Active connected members per room (live presence, in-memory)
// roomCode -> Map<socketId, { id, nickname, joinedAt }>
const liveMembers = new Map();

// Active consensus room delete requests (roomCode -> { requestId, requesterId, requesterName, requiredIds: Set, approvedIds: Set })
const deleteRequests = new Map();

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: process.env.ALLOWED_ORIGINS && process.env.ALLOWED_ORIGINS !== '*'
      ? process.env.ALLOWED_ORIGINS.split(',').map((s) => s.trim())
      : '*',
    methods: ['GET', 'POST'],
  },
  pingTimeout: 25000,
  pingInterval: 10000,
});

function hashPin(pin) {
  return crypto.createHash('sha256').update(String(pin)).digest('hex');
}

async function generateUniqueRoomCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  for (let attempt = 0; attempt < 25; attempt++) {
    let code = '';
    const bytes = crypto.randomBytes(6);
    for (let i = 0; i < 6; i++) {
      code += chars[bytes[i] % chars.length];
    }
    const exists = await Room.exists({ code });
    if (!exists) return code;
  }
  return crypto.randomBytes(4).toString('hex').toUpperCase();
}

function cleanName(raw, fallback) {
  const v = String(raw || '').trim().replace(/\s+/g, ' ').slice(0, 30);
  return v || fallback;
}

function getMemberList(code) {
  const map = liveMembers.get(code);
  if (!map) return [];
  return Array.from(map.values());
}

function addLiveMember(code, socketId, nickname) {
  let map = liveMembers.get(code);
  if (!map) {
    map = new Map();
    liveMembers.set(code, map);
  }
  const member = { id: socketId, nickname, joinedAt: Date.now() };
  map.set(socketId, member);
  return member;
}

function removeLiveMember(code, socketId) {
  const map = liveMembers.get(code);
  if (!map) return null;
  const member = map.get(socketId) || null;
  map.delete(socketId);
  if (map.size === 0) liveMembers.delete(code);
  return member;
}

async function fetchRecentMessages(roomCode) {
  const docs = await Message.find({ roomCode })
    .sort({ ts: -1 })
    .limit(MAX_MESSAGES_PER_ROOM)
    .lean();
  return docs.reverse().map((d) => ({
    id: d.id,
    roomCode: d.roomCode,
    type: d.type,
    senderId: d.senderId || undefined,
    senderName: d.senderName || undefined,
    text: d.text,
    ts: d.ts,
  }));
}

async function saveAndReturnMessage(data) {
  const doc = {
    id: crypto.randomUUID(),
    roomCode: data.roomCode,
    type: data.type,
    senderId: data.senderId || null,
    senderName: data.senderName || null,
    text: data.text,
    ts: Date.now(),
  };
  await Message.create(doc);
  await Room.updateOne({ code: data.roomCode }, { $set: { lastActiveAt: new Date() } });
  return {
    id: doc.id,
    roomCode: doc.roomCode,
    type: doc.type,
    senderId: doc.senderId || undefined,
    senderName: doc.senderName || undefined,
    text: doc.text,
    ts: doc.ts,
  };
}

async function leaveCurrentRoom(socket, reasonText) {
  const code = socket.data.roomCode;
  if (!code) return;

  socket.leave(code);
  socket.data.roomCode = null;
  socket.data.nickname = null;

  const member = removeLiveMember(code, socket.id);
  if (!member) return;

  // Re-evaluate any pending room delete vote if this member leaves/disconnects
  const pending = deleteRequests.get(code);
  if (pending) {
    pending.requiredIds.delete(socket.id);
    pending.approvedIds.delete(socket.id);
    if (pending.requiredIds.size === 0) {
      deleteRequests.delete(code);
    } else if (pending.approvedIds.size >= pending.requiredIds.size) {
      await executeRoomDelete(code, pending.requesterName);
      return;
    } else {
      io.to(code).emit('room:delete-progress', {
        roomCode: code,
        requestId: pending.requestId,
        requesterName: pending.requesterName,
        approvedCount: pending.approvedIds.size,
        totalCount: pending.requiredIds.size,
      });
    }
  }

  try {
    const sysMsg = await saveAndReturnMessage({
      roomCode: code,
      type: 'system',
      text: `${member.nickname} ${reasonText || 'left the room'}`,
    });
    io.to(code).emit('chat:message', sysMsg);
  } catch (err) {
    console.error('Error saving leave system message:', err.message);
  }

  io.to(code).emit('room:members', getMemberList(code));
  io.to(code).emit('chat:typing', {
    socketId: socket.id,
    nickname: member.nickname,
    isTyping: false,
  });
}

async function executeRoomDelete(code, initiatedBy) {
  deleteRequests.delete(code);
  const memberIds = Array.from((liveMembers.get(code) || new Map()).keys());
  liveMembers.delete(code);

  await Message.deleteMany({ roomCode: code });
  await Room.deleteOne({ code });

  io.to(code).emit('room:deleted', {
    roomCode: code,
    text: `Room permanently deleted (requested by ${initiatedBy}).`,
  });

  // Remove all sockets from the deleted Socket.IO room
  for (const sid of memberIds) {
    const s = io.sockets.sockets.get(sid);
    if (s) {
      s.leave(code);
      s.data.roomCode = null;
      s.data.nickname = null;
    }
  }
}

// ---- Health Endpoints ----
app.get('/', (_req, res) => {
  res.json({
    ok: true,
    service: 'tamil-calendar-chat-server',
    db: mongoose.connection.readyState === 1 ? 'connected' : 'disconnected',
    liveRooms: liveMembers.size,
  });
});

app.get('/health', (_req, res) => {
  res.json({
    ok: mongoose.connection.readyState === 1,
    db: mongoose.connection.readyState === 1 ? 'connected' : 'disconnected',
    liveRooms: liveMembers.size,
    uptimeSec: Math.floor(process.uptime()),
  });
});

// ---- Socket.IO Events ----
io.on('connection', (socket) => {
  socket.data.roomCode = null;
  socket.data.nickname = null;

  socket.on('room:create', async (payload, ack) => {
    const reply = typeof ack === 'function' ? ack : () => {};
    try {
      await leaveCurrentRoom(socket, 'left the room');

      const nickname = cleanName(payload?.nickname, 'Guest');
      const roomName = cleanName(payload?.roomName, 'Private Room');
      const rawPin = String(payload?.passcode || '').trim();
      const passcodeHash = rawPin ? hashPin(rawPin) : null;
      const code = await generateUniqueRoomCode();

      await Room.create({ code, name: roomName, passcodeHash });

      socket.join(code);
      socket.data.roomCode = code;
      socket.data.nickname = nickname;
      addLiveMember(code, socket.id, nickname);

      const sysMsg = await saveAndReturnMessage({
        roomCode: code,
        type: 'system',
        text: `${nickname} created the room`,
      });

      reply({
        ok: true,
        roomCode: code,
        roomName,
        hasPasscode: Boolean(passcodeHash),
        selfId: socket.id,
        members: getMemberList(code),
        messages: [sysMsg],
      });
    } catch (err) {
      console.error('room:create error:', err.message);
      reply({ ok: false, error: 'Could not create room. Please try again.' });
    }
  });

  socket.on('room:join', async (payload, ack) => {
    const reply = typeof ack === 'function' ? ack : () => {};
    try {
      const code = String(payload?.roomCode || '').trim().toUpperCase();
      if (!code || code.length < 4) {
        reply({ ok: false, error: 'Please enter a valid room code.' });
        return;
      }

      const room = await Room.findOne({ code }).lean();
      if (!room) {
        reply({ ok: false, error: 'Room not found. Check the room code.' });
        return;
      }

      if (room.passcodeHash) {
        const rawPin = String(payload?.passcode || '').trim();
        if (!rawPin || hashPin(rawPin) !== room.passcodeHash) {
          reply({ ok: false, error: 'Incorrect room PIN.' });
          return;
        }
      }

      await leaveCurrentRoom(socket, 'left the room');

      const nickname = cleanName(payload?.nickname, 'Guest');
      socket.join(code);
      socket.data.roomCode = code;
      socket.data.nickname = nickname;
      addLiveMember(code, socket.id, nickname);

      const sysMsg = await saveAndReturnMessage({
        roomCode: code,
        type: 'system',
        text: `${nickname} joined the room`,
      });

      const messages = await fetchRecentMessages(code);

      // Strictly notify only sockets in THIS room
      socket.to(code).emit('chat:message', sysMsg);
      io.to(code).emit('room:members', getMemberList(code));

      reply({
        ok: true,
        roomCode: code,
        roomName: room.name,
        hasPasscode: Boolean(room.passcodeHash),
        selfId: socket.id,
        members: getMemberList(code),
        messages,
      });
    } catch (err) {
      console.error('room:join error:', err.message);
      reply({ ok: false, error: 'Could not join room. Please try again.' });
    }
  });

  socket.on('chat:send', async (payload, ack) => {
    const reply = typeof ack === 'function' ? ack : () => {};
    try {
      const code = socket.data.roomCode;
      if (!code) {
        reply({ ok: false, error: 'You are not in a room.' });
        return;
      }

      const map = liveMembers.get(code);
      if (!map || !map.has(socket.id)) {
        reply({ ok: false, error: 'Room connection lost. Please rejoin.' });
        return;
      }

      const text = String(payload?.text || '').trim().slice(0, MAX_TEXT_LENGTH);
      if (!text) {
        reply({ ok: false, error: 'Cannot send an empty message.' });
        return;
      }

      const msg = await saveAndReturnMessage({
        roomCode: code,
        type: 'user',
        senderId: socket.id,
        senderName: socket.data.nickname || 'Guest',
        text,
      });

      // Strict room isolation: ONLY members inside `code` receive this message
      io.to(code).emit('chat:message', msg);
      io.to(code).emit('chat:typing', {
        socketId: socket.id,
        nickname: msg.senderName,
        isTyping: false,
      });

      reply({ ok: true, id: msg.id });
    } catch (err) {
      console.error('chat:send error:', err.message);
      reply({ ok: false, error: 'Failed to send message.' });
    }
  });

  socket.on('chat:delete', async (payload, ack) => {
    const reply = typeof ack === 'function' ? ack : () => {};
    try {
      const code = socket.data.roomCode;
      const messageId = String(payload?.messageId || '').trim();
      if (!code || !messageId) {
        reply({ ok: false, error: 'Invalid delete request.' });
        return;
      }

      // Strictly scoped to THIS room only
      const result = await Message.deleteOne({ id: messageId, roomCode: code, type: 'user' });
      if (result.deletedCount === 0) {
        reply({ ok: false, error: 'Message not found.' });
        return;
      }

      io.to(code).emit('chat:deleted', { roomCode: code, messageId });
      reply({ ok: true, messageId });
    } catch (err) {
      console.error('chat:delete error:', err.message);
      reply({ ok: false, error: 'Failed to delete message.' });
    }
  });

  socket.on('chat:clear', async (ack) => {
    const reply = typeof ack === 'function' ? ack : () => {};
    try {
      const code = socket.data.roomCode;
      if (!code) {
        reply({ ok: false, error: 'You are not in a room.' });
        return;
      }

      // Strictly clear messages ONLY for THIS roomCode
      await Message.deleteMany({ roomCode: code });
      const notice = await saveAndReturnMessage({
        roomCode: code,
        type: 'system',
        text: `${socket.data.nickname || 'Guest'} cleared the chat`,
      });

      io.to(code).emit('chat:cleared', { roomCode: code, notice });
      reply({ ok: true });
    } catch (err) {
      console.error('chat:clear error:', err.message);
      reply({ ok: false, error: 'Failed to clear chat.' });
    }
  });

  socket.on('room:delete-request', async (ack) => {
    const reply = typeof ack === 'function' ? ack : () => {};
    try {
      const code = socket.data.roomCode;
      if (!code) {
        reply({ ok: false, error: 'You are not in a room.' });
        return;
      }
      const membersMap = liveMembers.get(code);
      if (!membersMap || !membersMap.has(socket.id)) {
        reply({ ok: false, error: 'Room connection lost.' });
        return;
      }

      if (deleteRequests.has(code)) {
        reply({ ok: false, error: 'A delete request is already waiting for approval.' });
        return;
      }

      const requesterName = socket.data.nickname || 'Guest';
      const requiredIds = new Set(membersMap.keys());

      // Only 1 member online -> delete immediately
      if (requiredIds.size <= 1) {
        await executeRoomDelete(code, requesterName);
        reply({ ok: true, deleted: true });
        return;
      }

      const requestId = crypto.randomUUID();
      const approvedIds = new Set([socket.id]);
      deleteRequests.set(code, {
        requestId,
        requesterId: socket.id,
        requesterName,
        requiredIds,
        approvedIds,
      });

      const progressPayload = {
        roomCode: code,
        requestId,
        requesterName,
        approvedCount: approvedIds.size,
        totalCount: requiredIds.size,
      };

      io.to(code).emit('room:delete-progress', progressPayload);
      socket.to(code).emit('room:delete-prompt', progressPayload);

      reply({ ok: true, deleted: false, ...progressPayload });
    } catch (err) {
      console.error('room:delete-request error:', err.message);
      reply({ ok: false, error: 'Could not start room delete request.' });
    }
  });

  socket.on('room:delete-vote', async (payload, ack) => {
    const reply = typeof ack === 'function' ? ack : () => {};
    try {
      const code = socket.data.roomCode;
      const pending = code ? deleteRequests.get(code) : null;
      if (!code || !pending || pending.requestId !== payload?.requestId) {
        reply({ ok: false, error: 'Delete request is no longer active.' });
        return;
      }

      const voterName = socket.data.nickname || 'Guest';
      if (!payload?.approve) {
        deleteRequests.delete(code);
        io.to(code).emit('room:delete-cancelled', {
          roomCode: code,
          requestId: pending.requestId,
          text: `${voterName} rejected the room delete request.`,
        });
        reply({ ok: true, cancelled: true });
        return;
      }

      pending.approvedIds.add(socket.id);
      if (pending.approvedIds.size >= pending.requiredIds.size) {
        await executeRoomDelete(code, pending.requesterName);
        reply({ ok: true, deleted: true });
      } else {
        io.to(code).emit('room:delete-progress', {
          roomCode: code,
          requestId: pending.requestId,
          requesterName: pending.requesterName,
          approvedCount: pending.approvedIds.size,
          totalCount: pending.requiredIds.size,
        });
        reply({ ok: true, deleted: false });
      }
    } catch (err) {
      console.error('room:delete-vote error:', err.message);
      reply({ ok: false, error: 'Could not submit vote.' });
    }
  });

  socket.on('chat:typing', (payload) => {
    const code = socket.data.roomCode;
    if (!code) return;
    socket.to(code).emit('chat:typing', {
      socketId: socket.id,
      nickname: socket.data.nickname || 'Guest',
      isTyping: Boolean(payload?.isTyping),
    });
  });

  socket.on('room:leave', async (ack) => {
    await leaveCurrentRoom(socket, 'left the room');
    if (typeof ack === 'function') ack({ ok: true });
  });

  socket.on('disconnect', () => {
    leaveCurrentRoom(socket, 'disconnected').catch(() => {});
  });
});

async function start() {
  try {
    await mongoose.connect(MONGODB_URI, {
      serverSelectionTimeoutMS: 10000,
    });
    console.log('MongoDB connected successfully.');
    server.listen(PORT, '0.0.0.0', () => {
      console.log(`tamil-calendar-chat-server listening on http://0.0.0.0:${PORT}`);
    });
  } catch (err) {
    console.error('MongoDB connection failed:', err.message);
    process.exit(1);
  }
}

start();
