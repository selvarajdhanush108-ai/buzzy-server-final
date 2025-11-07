// server.js
require('dotenv').config();
const express = require('express');
const http = require('http');
const cors = require('cors');
const { Server } = require('socket.io');
const jwt = require('jsonwebtoken');
const Redis = require('redis');

const PORT = process.env.PORT || 3000;
const JWT_SECRET = process.env.JWT_SECRET || 'dev-secret';

const app = express();
app.use(cors());
app.use(express.json());

// In-memory store for latest locations (driverId -> payload)
const latestLocations = new Map();

// Optional: Redis client (node-redis v5)
let redisClient;
async function initRedis() {
  const url = (process.env.REDIS_URL || '').trim();
  if (!url) {
    console.log('REDIS_URL not set — running without Redis (in-memory only).');
    return;
  }
  try {
    redisClient = Redis.createClient({ url });
    redisClient.on('error', (err) => console.error('Redis error', err));
    await redisClient.connect();
    console.log('Connected to Redis at', url);
  } catch (err) {
    console.error('Failed to connect to Redis:', err);
    redisClient = null;
  }
}

// Simple health route
app.get('/', (req, res) => {
  res.json({ status: 'ok', ts: Date.now() });
});

// Get latest location for a driver (HTTP fallback)
app.get('/driver/:driverId/location', (req, res) => {
  const { driverId } = req.params;
  const loc = latestLocations.get(driverId);
  if (!loc) return res.status(404).json({ error: 'not found' });
  res.json(loc);
});

// Create HTTP server + Socket.IO
const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: '*', // in production list allowed origins
    methods: ['GET', 'POST']
  }
});

/** helper to verify JWT token (placeholder) */
function verifyToken(token) {
  try {
    return jwt.verify(token, JWT_SECRET);
  } catch (e) {
    return null;
  }
}

/**
 * Namespaces:
 *  /drivers    - drivers connect here and emit 'location:update'
 *  /passengers - passenger clients connect here to subscribe and receive updates
 */
const driversNs = io.of('/drivers');
const passengersNs = io.of('/passengers');

driversNs.on('connection', (socket) => {
  console.log('[drivers] connect', socket.id);

  socket.on('driver:auth', (payload, ack) => {
    // Accept either token or driverId directly (for testing)
    let driverId;
    if (payload?.token) {
      const user = verifyToken(payload.token);
      driverId = user?.sub || payload.driverId;
    } else {
      driverId = payload?.driverId;
    }
    if (!driverId) {
      ack && ack({ ok: false, error: 'auth_failed' });
      return socket.disconnect(true);
    }
    socket.data.driverId = driverId;
    socket.join(`driver:${driverId}`); // optional driver-specific room
    ack && ack({ ok: true });
    console.log(`[drivers] authenticated driver=${driverId} socket=${socket.id}`);
  });

  socket.on('location:update', async (loc) => {
    try {
      const driverId = loc.driverId || socket.data.driverId;
      if (!driverId || typeof loc.lat !== 'number' || typeof loc.lng !== 'number') {
        // bad payload
        return;
      }
      const payload = {
        driverId,
        lat: Number(loc.lat),
        lng: Number(loc.lng),
        speed: typeof loc.speed === 'number' ? loc.speed : null,
        bearing: typeof loc.bearing === 'number' ? loc.bearing : null,
        timestamp: loc.timestamp || Date.now()
      };

      // Store latest in memory
      latestLocations.set(driverId, payload);

      // Optionally persist to Redis (hash: drivers:locations)
      if (redisClient) {
        try {
          await redisClient.hSet('drivers:locations', driverId, JSON.stringify(payload));
        } catch (err) {
          console.warn('Redis write error', err);
        }
      }

      // Broadcast to passengers:
      // - specific driver room
      // - fleet room
      passengersNs.to(`driver:${driverId}`).emit('location:update', payload);
      passengersNs.to('fleet').emit('location:update', payload);
      // also emit to all connected passengers (conservative)
      passengersNs.emit('location:update', payload);
    } catch (err) {
      console.error('Error in location:update handler', err);
    }
  });

  socket.on('disconnect', (reason) => {
    console.log('[drivers] disconnect', socket.id, reason);
  });
});

passengersNs.on('connection', (socket) => {
  console.log('[passengers] connect', socket.id);

  socket.on('subscribe:driver', (driverId) => {
    if (!driverId) return;
    socket.join(`driver:${driverId}`);
    const loc = latestLocations.get(driverId);
    if (loc) socket.emit('location:update', loc);
  });

  socket.on('subscribe:fleet', async () => {
    socket.join('fleet');
    // Send current snapshot
    const all = Array.from(latestLocations.values());
    socket.emit('fleet:init', all);
  });

  socket.on('disconnect', () => {
    console.log('[passengers] disconnect', socket.id);
  });
});

async function start() {
  await initRedis();
  server.listen(PORT, () => {
    console.log(`Server listening on port ${PORT}`);
    console.log('Drivers namespace: /drivers  | Passengers namespace: /passengers');
  });
}

start().catch(err => {
  console.error('Startup error', err);
  process.exit(1);
});
