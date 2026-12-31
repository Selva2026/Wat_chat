# Tamil Calendar Private Room Chat Server (Node.js + Socket.IO)

Isolated, live room-based chat server with **no push/local notifications** and **strict per-room message isolation**.

## Features
- **Create Room** (`room:create`): generates a unique 6-character code, optional room name & optional PIN.
- **Join Room** (`room:join`): joins only with valid room code (and PIN if set).
- **100% Isolated Rooms**: messages, member lists, and typing indicators are emitted strictly with `io.to(roomCode)` / `socket.to(roomCode)` — separate rooms never see each other's messages.
- **Live & Notification-free**: keeps only the last 100 messages in memory per room; empty rooms auto-clean after `EMPTY_ROOM_TTL_MINUTES` (default `60`).

## Local Run
```bash
npm install
npm start
```
Server runs at `http://localhost:3000` (health check: `GET /health`).

## Deploy to Render / Railway (Free/Easy)
1. Push this folder to a GitHub repo.
2. Create a new **Web Service** on **Render** or **Railway**:
   - Build Command: `npm install`
   - Start Command: `npm start`
   - Optional Env Vars:
     - `ALLOWED_ORIGINS` (leave unset or `*` for Capacitor mobile apps)
     - `EMPTY_ROOM_TTL_MINUTES` (default `60`)
3. Copy your deployed HTTPS URL (e.g. `https://your-chat-server.onrender.com`).
4. Inside the app's hidden Chat page → tap the **Settings (⚙️) icon** → paste that URL → tap **Save & Connect**! *(No APK rebuild needed!)*
