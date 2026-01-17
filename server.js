require('dotenv').config();

const { Server } = require('socket.io');
const Redis = require('ioredis');

const PORT = process.env.PORT || 3001;
const LOG_LEVEL = process.env.LOG_LEVEL || 'info'; // debug, info, warn, error

// Structured logger with levels and context
const LOG_LEVELS = { debug: 0, info: 1, warn: 2, error: 3 };
const currentLevel = LOG_LEVELS[LOG_LEVEL] ?? LOG_LEVELS.info;

const logger = {
  _format(level, category, message, meta = {}) {
    const timestamp = new Date().toISOString();
    const metaStr = Object.keys(meta).length ? ` ${JSON.stringify(meta)}` : '';
    return `[${timestamp}] [${level.toUpperCase()}] [${category}] ${message}${metaStr}`;
  },

  debug(category, message, meta) {
    if (currentLevel <= LOG_LEVELS.debug) {
      console.log(this._format('debug', category, message, meta));
    }
  },

  info(category, message, meta) {
    if (currentLevel <= LOG_LEVELS.info) {
      console.log(this._format('info', category, message, meta));
    }
  },

  warn(category, message, meta) {
    if (currentLevel <= LOG_LEVELS.warn) {
      console.warn(this._format('warn', category, message, meta));
    }
  },

  error(category, message, meta) {
    if (currentLevel <= LOG_LEVELS.error) {
      console.error(this._format('error', category, message, meta));
    }
  },
};
const REDIS_PREFIX = process.env.REDIS_PREFIX || '';

const redis = new Redis({
  host: process.env.REDIS_HOST || '127.0.0.1',
  port: process.env.REDIS_PORT || 6379,
  password: process.env.REDIS_PASSWORD || null,
});

redis.on('connect', () => logger.info('redis', 'Connected to Redis'));
redis.on('error', (err) => logger.error('redis', 'Redis connection error', { error: err.message }));
redis.on('close', () => logger.warn('redis', 'Redis connection closed'));
redis.on('reconnecting', () => logger.info('redis', 'Reconnecting to Redis'));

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
  const clientIp = socket.handshake.address;
  const userAgent = socket.handshake.headers['user-agent'] || 'unknown';
  socket.data.connectedAt = Date.now();

  logger.info('connection', 'New socket connection', {
    socketId: socket.id,
    clientIp,
    userAgent: userAgent.substring(0, 100),
  });

  socket.on('join-room', async ({ room_code, token, display_name }) => {
    const joinStartTime = Date.now();

    try {
      if (!room_code || !token) {
        logger.warn('join-room', 'Join attempt with missing credentials', {
          socketId: socket.id,
          hasRoomCode: !!room_code,
          hasToken: !!token,
        });
        socket.emit('error', { message: 'Missing room_code or token', code: 'BAD_REQUEST' });
        return socket.disconnect();
      }

      logger.debug('join-room', 'Validating room token', {
        socketId: socket.id,
        roomCode: room_code,
        displayName: display_name,
      });

      // Validate token with Redis
      const valid = await redis.get(kToken(room_code, token));
      if (!valid) {
        logger.warn('join-room', 'Invalid room token rejected', {
          socketId: socket.id,
          roomCode: room_code,
          displayName: display_name,
        });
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

      const joinDuration = Date.now() - joinStartTime;
      logger.info('join-room', 'User joined room successfully', {
        socketId: socket.id,
        roomCode: room_code,
        displayName: socket.data.display_name,
        participantCount: participants.length,
        hasTimer: !!Object.keys(timerState).length,
        hasPresenter: !!presenter,
        joinDurationMs: joinDuration,
      });
    } catch (err) {
      logger.error('join-room', 'Join room failed', {
        socketId: socket.id,
        roomCode: room_code,
        displayName: display_name,
        error: err.message,
        stack: err.stack,
      });
      socket.emit('error', { message: 'Join failed', code: 'JOIN_FAILED' });
      socket.disconnect();
    }
  });

  // WebRTC signaling - critical for video connections
  socket.on('offer', ({ to, offer }) => {
    if (!to) {
      logger.warn('webrtc', 'Offer received without target peer', {
        from: socket.id,
        roomCode: socket.data.room_code,
      });
      return;
    }

    logger.debug('webrtc', 'SDP offer relayed', {
      from: socket.id,
      to,
      roomCode: socket.data.room_code,
      offerType: offer?.type,
      sdpLength: offer?.sdp?.length || 0,
    });

    io.to(to).emit('offer', { from: socket.id, offer });
  });

  socket.on('answer', ({ to, answer }) => {
    if (!to) {
      logger.warn('webrtc', 'Answer received without target peer', {
        from: socket.id,
        roomCode: socket.data.room_code,
      });
      return;
    }

    logger.debug('webrtc', 'SDP answer relayed', {
      from: socket.id,
      to,
      roomCode: socket.data.room_code,
      answerType: answer?.type,
      sdpLength: answer?.sdp?.length || 0,
    });

    io.to(to).emit('answer', { from: socket.id, answer });
  });

  socket.on('ice-candidate', ({ to, candidate }) => {
    if (!to) {
      logger.warn('webrtc', 'ICE candidate received without target peer', {
        from: socket.id,
        roomCode: socket.data.room_code,
      });
      return;
    }

    // Log ICE candidate details - helpful for debugging NAT traversal issues
    logger.debug('webrtc', 'ICE candidate relayed', {
      from: socket.id,
      to,
      roomCode: socket.data.room_code,
      candidateType: candidate?.candidate ? extractIceCandidateType(candidate.candidate) : 'null',
      sdpMid: candidate?.sdpMid,
      sdpMLineIndex: candidate?.sdpMLineIndex,
    });

    io.to(to).emit('ice-candidate', { from: socket.id, candidate });
  });

  // Helper to extract ICE candidate type from SDP string
  function extractIceCandidateType(candidateStr) {
    if (!candidateStr) return 'empty';
    if (candidateStr.includes('typ host')) return 'host';
    if (candidateStr.includes('typ srflx')) return 'srflx';
    if (candidateStr.includes('typ prflx')) return 'prflx';
    if (candidateStr.includes('typ relay')) return 'relay';
    return 'unknown';
  }

  // WebRTC connection state tracking (optional client event)
  socket.on('peer-connection-state', ({ peerId, state, iceState }) => {
    logger.info('webrtc', 'Peer connection state changed', {
      socketId: socket.id,
      peerId,
      roomCode: socket.data.room_code,
      connectionState: state,
      iceConnectionState: iceState,
    });
  });

  // WebRTC connection failure reporting (optional client event)
  socket.on('peer-connection-failed', ({ peerId, error, iceState, signalingState }) => {
    logger.error('webrtc', 'Peer connection failed', {
      socketId: socket.id,
      peerId,
      roomCode: socket.data.room_code,
      error,
      iceConnectionState: iceState,
      signalingState,
    });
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

      logger.info('timer', 'Timer started', {
        socketId: socket.id,
        roomCode: room_code,
        timerType: mode,
        durationSecs: remaining,
      });
    } catch (err) {
      logger.error('timer', 'Failed to start timer', {
        socketId: socket.id,
        roomCode: room_code,
        error: err.message,
      });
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

      logger.info('timer', 'Timer paused', {
        socketId: socket.id,
        roomCode: room_code,
        remainingSecs: remaining,
        elapsedSecs: elapsed,
      });
    } catch (err) {
      logger.error('timer', 'Failed to pause timer', {
        socketId: socket.id,
        roomCode: room_code,
        error: err.message,
      });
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

      const remaining = parseInt(timer.remaining || '0', 10);
      io.to(room_code).emit('timer-update', {
        status: 'running',
        remaining,
        started_at,
      });

      logger.info('timer', 'Timer resumed', {
        socketId: socket.id,
        roomCode: room_code,
        remainingSecs: remaining,
      });
    } catch (err) {
      logger.error('timer', 'Failed to resume timer', {
        socketId: socket.id,
        roomCode: room_code,
        error: err.message,
      });
    }
  });

  socket.on('reset-timer', async () => {
    const room_code = socket.data.room_code;
    if (!room_code) return;

    try {
      await redis.del(kTimer(room_code));
      io.to(room_code).emit('timer-update', { status: 'stopped' });

      logger.info('timer', 'Timer reset', {
        socketId: socket.id,
        roomCode: room_code,
      });
    } catch (err) {
      logger.error('timer', 'Failed to reset timer', {
        socketId: socket.id,
        roomCode: room_code,
        error: err.message,
      });
    }
  });

  // Screen sharing / presenter
  socket.on('start-presenting', async () => {
    const room_code = socket.data.room_code;
    if (!room_code) return;

    try {
      const previousPresenter = await redis.get(kPresenter(room_code));
      await redis.set(kPresenter(room_code), socket.id);
      io.to(room_code).emit('presenter-changed', { presenter_id: socket.id });

      logger.info('presenter', 'User started presenting', {
        socketId: socket.id,
        roomCode: room_code,
        displayName: socket.data.display_name,
        previousPresenter,
      });
    } catch (err) {
      logger.error('presenter', 'Failed to start presenting', {
        socketId: socket.id,
        roomCode: room_code,
        error: err.message,
      });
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

        logger.info('presenter', 'User stopped presenting', {
          socketId: socket.id,
          roomCode: room_code,
          displayName: socket.data.display_name,
        });
      }
    } catch (err) {
      logger.error('presenter', 'Failed to stop presenting', {
        socketId: socket.id,
        roomCode: room_code,
        error: err.message,
      });
    }
  });

  // Raise hand
  socket.on('raise-hand', ({ raised } = {}) => {
    const room_code = socket.data.room_code;
    if (!room_code) return;

    logger.debug('interaction', 'Hand raise state changed', {
      socketId: socket.id,
      roomCode: room_code,
      displayName: socket.data.display_name,
      raised: !!raised,
    });

    io.to(room_code).emit('hand-raised', { socket_id: socket.id, raised: !!raised });
  });

  // Chat relay (persistence handled elsewhere)
  socket.on('chat-message', ({ message, type } = {}) => {
    const room_code = socket.data.room_code;
    if (!room_code) return;

    logger.debug('chat', 'Message relayed', {
      socketId: socket.id,
      roomCode: room_code,
      displayName: socket.data.display_name,
      messageType: type || 'text',
      messageLength: message?.length || 0,
    });

    socket.to(room_code).emit('chat-message', {
      sender_id: socket.id,
      sender_name: socket.data.display_name,
      message,
      type: type || 'text',
      timestamp: Date.now(),
    });
  });

  // Cleanup on disconnect
  socket.on('disconnect', async (reason) => {
    const room_code = socket.data.room_code;
    const sessionDuration = socket.data.connectedAt ? Date.now() - socket.data.connectedAt : null;

    if (!room_code) {
      logger.info('disconnect', 'User disconnected (no room)', {
        socketId: socket.id,
        reason,
        sessionDurationMs: sessionDuration,
      });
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
      const wasPresenting = presenter === socket.id;
      if (wasPresenting) {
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

        logger.info('room', 'Room cleaned up (empty)', { roomCode: room_code });
      }

      logger.info('disconnect', 'User disconnected from room', {
        socketId: socket.id,
        roomCode: room_code,
        displayName: socket.data.display_name,
        reason,
        sessionDurationMs: sessionDuration,
        wasPresenting,
        remainingParticipants: remainingCount,
      });
    } catch (err) {
      logger.error('disconnect', 'Disconnect cleanup failed', {
        socketId: socket.id,
        roomCode: room_code,
        error: err.message,
        stack: err.stack,
      });
    }
  });
});

logger.info('server', 'FlowSync signaling server started', {
  port: PORT,
  logLevel: LOG_LEVEL,
  redisHost: process.env.REDIS_HOST || '127.0.0.1',
  redisPort: process.env.REDIS_PORT || 6379,
});
