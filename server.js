const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');
const { WebcastPushConnection } = require('tiktok-live-connector');

const app = express();
const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST']
  }
});

app.use(cors());
app.use(express.json());

// Health check
app.get('/', (req, res) => {
  res.json({ status: 'online', message: 'TikTok Live Reader Server' });
});

// Store active connections
const activeConnections = new Map();

io.on('connection', (socket) => {
  console.log('Client connected:', socket.id);

  // Client requests to connect to a TikTok username
  socket.on('connect_tiktok', async (username) => {
    const cleanUser = username.replace('@', '').trim();
    console.log(`Connecting to @${cleanUser}...`);

    // Disconnect existing if any
    if (activeConnections.has(socket.id)) {
      try { activeConnections.get(socket.id).disconnect(); } catch(e) {}
      activeConnections.delete(socket.id);
    }

    const tiktok = new WebcastPushConnection(cleanUser, {
      processInitialData: false,
      enableExtendedGiftInfo: true,
      enableWebsocketUpgrade: true,
      requestPollingIntervalMs: 2000,
      clientParams: {
        app_language: 'pt-BR',
        device_platform: 'web'
      }
    });

    activeConnections.set(socket.id, tiktok);

    // ── CHAT ──
    tiktok.on('chat', (data) => {
      socket.emit('chat', {
        type: 'chat',
        user: data.uniqueId || data.nickname || 'Anônimo',
        nickname: data.nickname || data.uniqueId,
        text: data.comment,
        profilePic: data.profilePictureUrl,
        isSubscriber: data.isSubscriber || false,
        followRole: data.followRole || 0
      });
    });

    // ── GIFT ──
    tiktok.on('gift', (data) => {
      // Only emit when gift streak ends or is a non-repeatable gift
      if (data.giftType === 1 && !data.repeatEnd) return;

      socket.emit('gift', {
        type: 'gift',
        user: data.uniqueId || data.nickname || 'Alguém',
        nickname: data.nickname || data.uniqueId,
        giftName: data.giftName || 'presente',
        giftId: data.giftId,
        qty: data.repeatCount || data.diamondCount || 1,
        diamonds: data.diamondCount || 0,
        profilePic: data.profilePictureUrl
      });
    });

    // ── FOLLOW ──
    tiktok.on('follow', (data) => {
      socket.emit('follow', {
        type: 'follow',
        user: data.uniqueId || data.nickname || 'Alguém',
        nickname: data.nickname || data.uniqueId,
        profilePic: data.profilePictureUrl
      });
    });

    // ── LIKE ──
    tiktok.on('like', (data) => {
      socket.emit('like', {
        type: 'like',
        user: data.uniqueId || data.nickname || 'Alguém',
        likeCount: data.likeCount || 1,
        totalLikeCount: data.totalLikeCount || 0
      });
    });

    // ── SHARE ──
    tiktok.on('share', (data) => {
      socket.emit('share', {
        type: 'share',
        user: data.uniqueId || data.nickname || 'Alguém',
        nickname: data.nickname || data.uniqueId
      });
    });

    // ── VIEWER COUNT ──
    tiktok.on('roomUser', (data) => {
      socket.emit('viewers', {
        count: data.viewerCount || 0
      });
    });

    // ── SUBSCRIBE ──
    tiktok.on('subscribe', (data) => {
      socket.emit('subscribe', {
        type: 'subscribe',
        user: data.uniqueId || data.nickname || 'Alguém',
        nickname: data.nickname || data.uniqueId
      });
    });

    // ── CONNECTION EVENTS ──
    tiktok.on('connected', (state) => {
      console.log(`Connected to @${cleanUser}`);
      socket.emit('status', { connected: true, username: cleanUser, roomId: state.roomId });
    });

    tiktok.on('disconnected', () => {
      console.log(`Disconnected from @${cleanUser}`);
      socket.emit('status', { connected: false, username: cleanUser });
    });

    tiktok.on('error', (err) => {
      console.error('TikTok error:', err.message);
      socket.emit('error', { message: err.message || 'Erro ao conectar' });
    });

    // Connect
    try {
      await tiktok.connect();
    } catch (err) {
      console.error('Connection error:', err.message);
      socket.emit('error', { message: err.message || 'Não foi possível conectar. Verifique se a live está ao vivo.' });
    }
  });

  // Client requests disconnect
  socket.on('disconnect_tiktok', () => {
    if (activeConnections.has(socket.id)) {
      try { activeConnections.get(socket.id).disconnect(); } catch(e) {}
      activeConnections.delete(socket.id);
    }
    socket.emit('status', { connected: false });
  });

  // Cleanup on socket disconnect
  socket.on('disconnect', () => {
    console.log('Client disconnected:', socket.id);
    if (activeConnections.has(socket.id)) {
      try { activeConnections.get(socket.id).disconnect(); } catch(e) {}
      activeConnections.delete(socket.id);
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Server running on port ${PORT}`);
});
