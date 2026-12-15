const express = require('express');
const http = require('http');
const path = require('path');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const PORT = process.env.PORT || 3000;
app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

// Queue of waiting users: { socketId, alias, interests }
let waitingQueue = [];
// Active pairs: socketId -> partnerSocketId
const activePairs = new Map();

function broadcastOnlineCount() {
  io.emit('online_count', io.engine.clientsCount);
}

function disconnectPartner(socketId, notify = true) {
  const partnerId = activePairs.get(socketId);
  if (partnerId) {
    activePairs.delete(socketId);
    activePairs.delete(partnerId);
    if (notify) {
      io.to(partnerId).emit('partner_left');
    }
  }
  waitingQueue = waitingQueue.filter((u) => u.socketId !== socketId);
}

function tryMatch(user) {
  // Prefer a waiting user who shares at least one interest
  let matchIndex = waitingQueue.findIndex(
    (other) =>
      other.socketId !== user.socketId &&
      other.interests.some((tag) => user.interests.includes(tag))
  );
  if (matchIndex === -1) {
    matchIndex = waitingQueue.findIndex((other) => other.socketId !== user.socketId);
  }

  if (matchIndex === -1) {
    waitingQueue.push(user);
    return;
  }

  const partner = waitingQueue.splice(matchIndex, 1)[0];
  activePairs.set(user.socketId, partner.socketId);
  activePairs.set(partner.socketId, user.socketId);

  const shared = user.interests.filter((t) => partner.interests.includes(t));

  io.to(user.socketId).emit('matched', {
    partnerAlias: partner.alias,
    sharedInterests: shared,
  });
  io.to(partner.socketId).emit('matched', {
    partnerAlias: user.alias,
    sharedInterests: shared,
  });
}

io.on('connection', (socket) => {
  broadcastOnlineCount();

  socket.on('find_stranger', ({ alias, interests }) => {
    disconnectPartner(socket.id, true);
    const cleanAlias = (alias || 'Anonymous').slice(0, 20);
    const cleanInterests = Array.isArray(interests) ? interests.slice(0, 8) : [];
    tryMatch({ socketId: socket.id, alias: cleanAlias, interests: cleanInterests });
  });

  socket.on('send_message', (text) => {
    const partnerId = activePairs.get(socket.id);
    if (!partnerId || typeof text !== 'string') return;
    const clean = text.trim().slice(0, 1000);
    if (!clean) return;
    io.to(partnerId).emit('receive_message', clean);
  });

  socket.on('typing', (isTyping) => {
    const partnerId = activePairs.get(socket.id);
    if (partnerId) {
      io.to(partnerId).emit('partner_typing', Boolean(isTyping));
    }
  });

  socket.on('leave_chat', () => {
    disconnectPartner(socket.id, true);
  });

  socket.on('disconnect', () => {
    disconnectPartner(socket.id, true);
    broadcastOnlineCount();
  });
});

server.listen(PORT, () => {
  console.log(`VibeMeet running on http://localhost:${PORT}`);
});
