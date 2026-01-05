require('dotenv').config();

const { Server } = require('socket.io');
const Redis = require('ioredis');

const PORT = process.env.PORT || 3001;
const REDIS_PREFIX = process.env.REDIS_PREFIX || '';

const redis = new Redis({
  host: process.env.REDIS_HOST || '127.0.0.1',
  port: process.env.REDIS_PORT || 6379,
  password: process.env.REDIS_PASSWORD || null,
});

redis.on('connect', () => console.log('Connected to Redis'));
redis.on('error', (err) => console.error('Redis error:', err));

// Helper to build Redis keys with prefix
const key = (suffix) => `${REDIS_PREFIX}${suffix}`;

// Redis key helpers (all prefixed)
const kToken = (room, token) => key(`room:${room}:token:${token}`);
const kParticipantIds = (room) => key(`room:${room}:participants`);             // SET of socket ids
const kParticipantMeta = (room) => key(`room:${room}:participants_meta`);       // HASH socketId => display_name
const kTimer = (room) => key(`room:${room}:timer`);                             // HASH timer fields
const kPresenter = (room) => key(`room:${room}:presenter`);                     // STRING socketId

const io = new Server(PORT, {
  cors: { origin: '*', methods: ['GET', 'POST'] },
});

io.on('connection', (socket) => {
  console.log('User connected:', socket.id);

  socket.on('join-room', async ({ room_code, token, display_name }) => {
    try {
      if (!room_code || !token) {
        socket.emit('error', { message: 'Missing room_code or token', code: 'BAD_REQUEST' });
        return socket.disconnect();
      }

      // Validate token with Redis
      const valid = await redis.get(kToken(room_code, token));
      if (!valid) {
        socket.emit('error', { message: 'Invalid room token', code: 'INVALID_TOKEN' });
        return socket.disconnect();
      }

      // Join socket.io room
      socket.join(room_code);
      socket.data.room_code = room_code;
      socket.data.display_name = display_name || 'Anonymous';

      // Persist participant state in Redis (single source of truth)
      await redis
        .multi()
        .sadd(kParticipantIds(room_code), socket.id)
        .hset(kParticipantMeta(room_code), socket.id, socket.data.display_name)
        .exec();

      // Fetch current room state
      const [participantMeta, timerState, presenter] = await Promise.all([
        redis.hgetall(kParticipantMeta(room_code)),
        redis.hgetall(kTimer(room_code)),
        redis.get(kPresenter(room_code)),
      ]);

      const participants = Object.entries(participantMeta).map(([id, name]) => ({
        socket_id: id,
        display_name: name,
      }));

      socket.emit('room-joined', {
        participants,
        timer_state: Object.keys(timerState).length ? timerState : null,
        presenter: presenter || null,
      });

      socket.to(room_code).emit('user-joined', {
        socket_id: socket.id,
        display_name: socket.data.display_name,
      });

      console.log(`${socket.data.display_name} joined room ${room_code}`);
    } catch (err) {
      console.error('join-room error:', err);
      socket.emit('error', { message: 'Join failed', code: 'JOIN_FAILED' });
      socket.disconnect();
    }
  });

  // WebRTC signaling
  socket.on('offer', ({ to, offer }) => {
    if (!to) return;
    io.to(to).emit('offer', { from: socket.id, offer });
  });

  socket.on('answer', ({ to, answer }) => {
    if (!to) return;
    io.to(to).emit('answer', { from: socket.id, answer });
  });

  socket.on('ice-candidate', ({ to, candidate }) => {
    if (!to) return;
    io.to(to).emit('ice-candidate', { from: socket.id, candidate });
  });

  // Timer controls
  socket.on('start-timer', async ({ type } = {}) => {
    const room_code = socket.data.room_code;
    if (!room_code) return;

    const durations = { work: 1500, short_break: 300, long_break: 900 };
    const mode = type || 'work';
    const remaining = durations[mode] ?? 1500;

    const timerData = {
      status: 'running',
      type: mode,
      remaining: String(remaining),
      started_at: String(Date.now()),
    };

    try {
      await redis.hmset(kTimer(room_code), timerData);
      io.to(room_code).emit('timer-update', timerData);
    } catch (err) {
      console.error('start-timer error:', err);
    }
  });

  socket.on('pause-timer', async () => {
    const room_code = socket.data.room_code;
    if (!room_code) return;

    try {
      const timer = await redis.hgetall(kTimer(room_code));
      if (!timer || timer.status !== 'running') return;

      const startedAt = parseInt(timer.started_at || '0', 10);
      const remaining0 = parseInt(timer.remaining || '0', 10);
      if (!startedAt) return;

      const elapsed = Math.floor((Date.now() - startedAt) / 1000);
      const remaining = Math.max(0, remaining0 - elapsed);

      await redis.hmset(kTimer(room_code), {
        status: 'paused',
        remaining: String(remaining),
        paused_at: String(Date.now()),
      });

      io.to(room_code).emit('timer-update', { status: 'paused', remaining });
    } catch (err) {
      console.error('pause-timer error:', err);
    }
  });

  socket.on('resume-timer', async () => {
    const room_code = socket.data.room_code;
    if (!room_code) return;

    try {
      const timer = await redis.hgetall(kTimer(room_code));
      if (!timer || timer.status !== 'paused') return;

      const started_at = Date.now();

      await redis.hmset(kTimer(room_code), {
        status: 'running',
        started_at: String(started_at),
        // keep existing remaining
      });

      io.to(room_code).emit('timer-update', {
        status: 'running',
        remaining: parseInt(timer.remaining || '0', 10),
        started_at,
      });
    } catch (err) {
      console.error('resume-timer error:', err);
    }
  });

  socket.on('reset-timer', async () => {
    const room_code = socket.data.room_code;
    if (!room_code) return;

    try {
      await redis.del(kTimer(room_code));
      io.to(room_code).emit('timer-update', { status: 'stopped' });
    } catch (err) {
      console.error('reset-timer error:', err);
    }
  });

  // Screen sharing / presenter
  socket.on('start-presenting', async () => {
    const room_code = socket.data.room_code;
    if (!room_code) return;

    try {
      await redis.set(kPresenter(room_code), socket.id);
      io.to(room_code).emit('presenter-changed', { presenter_id: socket.id });
    } catch (err) {
      console.error('start-presenting error:', err);
    }
  });

  socket.on('stop-presenting', async () => {
    const room_code = socket.data.room_code;
    if (!room_code) return;

    try {
      const currentPresenter = await redis.get(kPresenter(room_code));
      if (currentPresenter === socket.id) {
        await redis.del(kPresenter(room_code));
        io.to(room_code).emit('presenter-changed', { presenter_id: null });
      }
    } catch (err) {
      console.error('stop-presenting error:', err);
    }
  });

  // Raise hand
  socket.on('raise-hand', ({ raised } = {}) => {
    const room_code = socket.data.room_code;
    if (!room_code) return;

    io.to(room_code).emit('hand-raised', { socket_id: socket.id, raised: !!raised });
  });

  // Chat relay (persistence handled elsewhere)
  socket.on('chat-message', ({ message, type } = {}) => {
    const room_code = socket.data.room_code;
    if (!room_code) return;

    socket.to(room_code).emit('chat-message', {
      sender_id: socket.id,
      sender_name: socket.data.display_name,
      message,
      type: type || 'text',
      timestamp: Date.now(),
    });
  });

  // Cleanup on disconnect
  socket.on('disconnect', async () => {
    const room_code = socket.data.room_code;
    if (!room_code) {
      console.log('User disconnected:', socket.id);
      return;
    }

    try {
      // Remove participant from Redis
      await redis
        .multi()
        .srem(kParticipantIds(room_code), socket.id)
        .hdel(kParticipantMeta(room_code), socket.id)
        .exec();

      socket.to(room_code).emit('user-left', { socket_id: socket.id });

      // Clear presenter if this user was presenting
      const presenter = await redis.get(kPresenter(room_code));
      if (presenter === socket.id) {
        await redis.del(kPresenter(room_code));
        io.to(room_code).emit('presenter-changed', { presenter_id: null });
      }

      // Optional cleanup: if room is empty, delete ephemeral room state (NOT the token)
      const remainingCount = await redis.scard(kParticipantIds(room_code));
      if (remainingCount === 0) {
        await redis
          .multi()
          .del(kParticipantIds(room_code))
          .del(kParticipantMeta(room_code))
          .del(kTimer(room_code))
          .del(kPresenter(room_code))
          .exec();
      }

      console.log(`User ${socket.id} left room ${room_code}`);
    } catch (err) {
      console.error('disconnect cleanup error:', err);
    }
  });
});

console.log(`FlowSync signaling server running on port ${PORT}`);
