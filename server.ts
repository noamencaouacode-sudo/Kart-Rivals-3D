import express from 'express';
import http from 'http';
import path from 'path';
import fs from 'fs';
import { fileURLToPath } from 'url';
import { WebSocketServer, WebSocket } from 'ws';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = Number(process.env.PORT || 3000);
const IS_PRODUCTION = process.env.NODE_ENV === 'production';
// API_ONLY=true : le serveur ne sert que le WebSocket et l'API (front hébergé ailleurs, ex. Netlify).
const API_ONLY = String(process.env.API_ONLY ?? '').toLowerCase() === 'true';
// ALLOWED_ORIGINS : liste d'origines séparées par des virgules (ex. https://monsite.netlify.app).
const ALLOWED_ORIGINS = String(process.env.ALLOWED_ORIGINS ?? '')
  .split(',')
  .map((o) => o.trim().replace(/\/+$/, ''))
  .filter(Boolean);

function isOriginAllowed(origin: string | undefined): boolean {
  if (ALLOWED_ORIGINS.length === 0) {
    // Aucune liste : tout est accepté en développement, refusé en production
    // (sauf les clients sans en-tête Origin, ex. outils de test).
    return !IS_PRODUCTION || !origin;
  }
  if (!origin) return false;
  return ALLOWED_ORIGINS.includes(origin.replace(/\/+$/, ''));
}
const WAIT_DURATION_MS = 20_000;
const STATE_BROADCAST_INTERVAL_MS = 50; // 20 Hz state sync
const ROOM_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

const BOT_DRIVER_IDS = [
  'maya', 'bruno', 'ines', 'kaito', 'chloe', 'enzo', 'zoe', 'omar',
  'clara', 'diego', 'sora', 'viktor', 'lina', 'theo', 'nora', 'malo',
  'elena', 'axel', 'jade', 'hugo', 'aria', 'ryan', 'yuna', 'leo',
];
const BOT_DRIVER_NAMES = [
  'Maya', 'Bruno', 'Inès', 'Kaito', 'Chloé', 'Enzo', 'Zoé', 'Omar',
  'Clara', 'Diego', 'Sora', 'Viktor', 'Lina', 'Théo', 'Nora', 'Malo',
  'Elena', 'Axel', 'Jade', 'Hugo', 'Aria', 'Ryan', 'Yuna', 'Léo',
];
const BOT_VEHICLE_IDS = [
  'gt-strada', 'f1-pulse', 'buggy-dune', 'proto-hyper', 'rally-x', 'apex-kart',
  'viper-rs', 'monza-90', 'titan-4x4', 'mirage-lmp', 'solaris-gt', 'chrono-e1',
];
const BOT_WHEEL_IDS = ['sport', 'slick', 'offroad', 'gold-turbo', 'aero-disc', 'mesh-classic'];
const BOT_SPOILER_IDS = ['standard', 'gt-wing', 'twin-turbo', 'f1-tall', 'roll-raid', 'ducktail'];
const BOT_GLIDER_IDS = ['delta', 'carbon-wing', 'sky-para', 'solar-wings', 'bat-night', 'jet-stealth'];
const BOT_PAINT_IDS = ['cobalt', 'emerald', 'amber', 'obsidian', 'ruby-pearl', 'violet', 'orange-f1', 'cyan-ice'];
const BOT_PAINT_HEX = [
  '#2563eb', '#059669', '#d97706', '#e11d48', '#7c3aed', '#0891b2',
  '#ea580c', '#15803d', '#be123c', '#4f46e5', '#0d9488', '#ca8a04',
];

type CarBuildPayload = {
  vehicleId: string;
  wheelId: string;
  spoilerId: string;
  gliderId: string;
  paintId: string;
  engineId?: string;
  batteryId?: string;
  suspensionId?: string;
  brakeId?: string;
};

type RemoteRaceState = {
  playerId: string;
  x: number;
  y: number;
  z: number;
  yaw: number;
  speed: number;
  steerAngle: number;
  lap: number;
  t: number;
  progressTotal: number;
  gliding: boolean;
  drifting: boolean;
  driftLevel: number;
  boostActive: boolean;
  rocketActive: boolean;
  shieldActive: boolean;
  starActive: boolean;
  freezeActive: boolean;
  spinoutActive: boolean;
  finished: boolean;
  finishTimeMs: number;
};

type RoomPlayer = {
  playerId: string;
  name: string;
  driverId: string;
  build: CarBuildPayload;
  paintHex: string;
  slotIndex: number;
  connected: boolean;
  ws: WebSocket | null;
  lastState: RemoteRaceState | null;
};

type RaceSlot = {
  slotIndex: number;
  isBot: boolean;
  playerId?: string;
  name: string;
  driverId: string;
  build: CarBuildPayload;
  paintHex: string;
};

type Room = {
  code: string;
  isPublic: boolean;
  hostPlayerId: string;
  trackId: string;
  laps: number;
  racerCount: number;
  distanceId: string;
  difficultyId: string;
  status: 'waiting' | 'racing' | 'finished';
  createdAt: number;
  waitEndsAt: number;
  startedAt: number | null;
  players: Map<string, RoomPlayer>;
  slots: RaceSlot[];
  waitInterval: ReturnType<typeof setInterval> | null;
  syncInterval: ReturnType<typeof setInterval> | null;
};

const rooms = new Map<string, Room>();
const socketMeta = new WeakMap<WebSocket, { playerId: string; roomCode: string | null }>();

function generateId(prefix: string): string {
  return `${prefix}_${Math.random().toString(36).slice(2, 10)}${Date.now().toString(36).slice(-4)}`;
}

function generateRoomCode(): string {
  for (let attempt = 0; attempt < 50; attempt++) {
    let code = '';
    for (let i = 0; i < 4; i++) {
      code += ROOM_CHARS[Math.floor(Math.random() * ROOM_CHARS.length)];
    }
    if (!rooms.has(code)) return code;
  }
  return Math.random().toString(36).slice(2, 6).toUpperCase();
}

function safeSend(ws: WebSocket | null, payload: unknown): void {
  if (!ws || ws.readyState !== WebSocket.OPEN) return;
  try {
    ws.send(JSON.stringify(payload));
  } catch {
    // Ignore transient send errors
  }
}

function broadcast(room: Room, payload: unknown, excludePlayerId?: string): void {
  const data = JSON.stringify(payload);
  for (const player of room.players.values()) {
    if (excludePlayerId && player.playerId === excludePlayerId) continue;
    if (player.ws && player.ws.readyState === WebSocket.OPEN) {
      try {
        player.ws.send(data);
      } catch {
        // Ignore send errors
      }
    }
  }
}

function sanitizeName(raw: unknown): string {
  const str = typeof raw === 'string' ? raw.trim() : '';
  const cleaned = str.replace(/[^\p{L}\p{N}\s\-_.]/gu, '').slice(0, 18);
  return cleaned || 'Pilote';
}

function buildPaintHex(paintId: string): string {
  const map: Record<string, string> = {
    crimson: '#d92626', cobalt: '#0284c7', emerald: '#059669', amber: '#d97706',
    obsidian: '#18181b', pearl: '#f1f5f9', 'ruby-pearl': '#be123c', 'silver-gt': '#cbd5e1',
    indigo: '#312e81', violet: '#7c3aed', 'orange-f1': '#ea580c', gold: '#ca8a04',
    'olive-matte': '#3f6212', 'cyan-ice': '#06b6d4', graphite: '#475569', 'rose-quartz': '#f43f5e',
    bronze: '#92400e', lime: '#65a30d', 'teal-deep': '#0f766e', magenta: '#c026d3',
    'sand-matte': '#d6b48c', champagne: '#eab308', 'midnight-blue': '#1e3a8a', coral: '#fb7185',
  };
  return map[paintId] ?? '#2563eb';
}

function serializeRoomState(room: Room) {
  const secondsLeft = room.status === 'waiting'
    ? Math.max(0, Math.ceil((room.waitEndsAt - Date.now()) / 1000))
    : 0;
  const players = Array.from(room.players.values())
    .sort((a, b) => a.slotIndex - b.slotIndex)
    .map((p) => ({
      playerId: p.playerId,
      name: p.name,
      driverId: p.driverId,
      vehicleId: p.build.vehicleId,
      paintHex: p.paintHex,
      slotIndex: p.slotIndex,
      connected: p.connected,
    }));
  return {
    code: room.code,
    isPublic: room.isPublic,
    hostPlayerId: room.hostPlayerId,
    trackId: room.trackId,
    laps: room.laps,
    racerCount: room.racerCount,
    distanceId: room.distanceId,
    difficultyId: room.difficultyId,
    status: room.status,
    secondsLeft,
    waitDurationSec: Math.round(WAIT_DURATION_MS / 1000),
    players,
    botFillCount: Math.max(0, room.racerCount - players.length),
  };
}

function cleanupRoom(room: Room): void {
  if (room.waitInterval) {
    clearInterval(room.waitInterval);
    room.waitInterval = null;
  }
  if (room.syncInterval) {
    clearInterval(room.syncInterval);
    room.syncInterval = null;
  }
  rooms.delete(room.code);
}

function startRoomRace(room: Room): void {
  if (room.status !== 'waiting') return;
  if (room.waitInterval) {
    clearInterval(room.waitInterval);
    room.waitInterval = null;
  }

  const connectedPlayers = Array.from(room.players.values()).filter((p) => p.connected);
  if (connectedPlayers.length === 0) {
    cleanupRoom(room);
    return;
  }

  room.status = 'racing';
  room.startedAt = Date.now();

  const usedDrivers = new Set(connectedPlayers.map((p) => p.driverId));
  const slots: RaceSlot[] = [];

  connectedPlayers.forEach((p, idx) => {
    p.slotIndex = idx;
    slots.push({
      slotIndex: idx,
      isBot: false,
      playerId: p.playerId,
      name: p.name,
      driverId: p.driverId,
      build: p.build,
      paintHex: p.paintHex,
    });
  });

  // Fill every remaining slot up to racerCount with bots
  let botIdx = 0;
  for (let slotIndex = slots.length; slotIndex < room.racerCount; slotIndex++) {
    let pickIdx = botIdx;
    while (pickIdx < botIdx + BOT_DRIVER_IDS.length) {
      const candidate = BOT_DRIVER_IDS[pickIdx % BOT_DRIVER_IDS.length];
      if (!usedDrivers.has(candidate)) {
        usedDrivers.add(candidate);
        break;
      }
      pickIdx++;
    }
    const finalIdx = pickIdx % BOT_DRIVER_IDS.length;
    slots.push({
      slotIndex,
      isBot: true,
      name: BOT_DRIVER_NAMES[finalIdx],
      driverId: BOT_DRIVER_IDS[finalIdx],
      build: {
        vehicleId: BOT_VEHICLE_IDS[(botIdx * 3 + 1) % BOT_VEHICLE_IDS.length],
        wheelId: BOT_WHEEL_IDS[(botIdx * 2) % BOT_WHEEL_IDS.length],
        spoilerId: BOT_SPOILER_IDS[(botIdx * 2 + 1) % BOT_SPOILER_IDS.length],
        gliderId: BOT_GLIDER_IDS[(botIdx * 3 + 2) % BOT_GLIDER_IDS.length],
        paintId: BOT_PAINT_IDS[botIdx % BOT_PAINT_IDS.length],
      },
      paintHex: BOT_PAINT_HEX[botIdx % BOT_PAINT_HEX.length],
    });
    botIdx++;
  }

  room.slots = slots;

  broadcast(room, {
    type: 'race:start',
    config: {
      roomCode: room.code,
      trackId: room.trackId,
      laps: room.laps,
      racerCount: room.racerCount,
      distanceId: room.distanceId,
      difficultyId: room.difficultyId,
      startedAt: room.startedAt,
      slots,
    },
  });

  room.syncInterval = setInterval(() => {
    const states: RemoteRaceState[] = [];
    for (const p of room.players.values()) {
      if (p.connected && p.lastState) {
        states.push(p.lastState);
      }
    }
    if (states.length > 0) {
      broadcast(room, { type: 'race:states', states });
    }
  }, STATE_BROADCAST_INTERVAL_MS);
}

function createRoom(options: {
  isPublic: boolean;
  hostPlayerId: string;
  trackId: string;
  laps: number;
  racerCount: number;
  distanceId: string;
  difficultyId: string;
}): Room {
  const code = generateRoomCode();
  const racerCount = Math.max(2, Math.min(12, Math.round(options.racerCount || 6)));
  const laps = Math.max(1, Math.min(10, Math.round(options.laps || 3)));
  const room: Room = {
    code,
    isPublic: options.isPublic,
    hostPlayerId: options.hostPlayerId,
    trackId: options.trackId || 'cote-dazur',
    laps,
    racerCount,
    distanceId: options.distanceId || 'standard',
    difficultyId: options.difficultyId || 'normal',
    status: 'waiting',
    createdAt: Date.now(),
    waitEndsAt: Date.now() + WAIT_DURATION_MS,
    startedAt: null,
    players: new Map(),
    slots: [],
    waitInterval: null,
    syncInterval: null,
  };

  room.waitInterval = setInterval(() => {
    if (room.status !== 'waiting') {
      if (room.waitInterval) {
        clearInterval(room.waitInterval);
        room.waitInterval = null;
      }
      return;
    }
    if (room.players.size === 0) {
      cleanupRoom(room);
      return;
    }
    if (Date.now() >= room.waitEndsAt) {
      startRoomRace(room);
    } else {
      broadcast(room, { type: 'room:state', room: serializeRoomState(room) });
    }
  }, 500);

  rooms.set(code, room);
  return room;
}

function leaveCurrentRoom(ws: WebSocket): void {
  const meta = socketMeta.get(ws);
  if (!meta || !meta.roomCode) return;
  const room = rooms.get(meta.roomCode);
  meta.roomCode = null;
  if (!room) return;

  const player = room.players.get(meta.playerId);
  if (!player) return;

  if (room.status === 'waiting') {
    room.players.delete(meta.playerId);
    if (room.players.size === 0) {
      cleanupRoom(room);
      return;
    }
    // Re-index remaining slots & transfer host if needed
    let idx = 0;
    for (const p of room.players.values()) {
      p.slotIndex = idx++;
    }
    if (room.hostPlayerId === meta.playerId) {
      const nextHost = room.players.values().next().value;
      if (nextHost) room.hostPlayerId = nextHost.playerId;
    }
    broadcast(room, { type: 'room:state', room: serializeRoomState(room) });
  } else {
    player.connected = false;
    player.ws = null;
    broadcast(room, { type: 'player:left', playerId: meta.playerId });
    const anyLeft = Array.from(room.players.values()).some((p) => p.connected);
    if (!anyLeft) {
      cleanupRoom(room);
    }
  }
}

function addPlayerToRoom(
  ws: WebSocket,
  room: Room,
  playerId: string,
  payload: { name?: unknown; driverId?: unknown; build?: unknown }
): boolean {
  if (room.status !== 'waiting') {
    safeSend(ws, { type: 'error', message: 'Cette course a déjà démarré.' });
    return false;
  }
  if (room.players.size >= room.racerCount && !room.players.has(playerId)) {
    safeSend(ws, { type: 'error', message: 'Ce salon est complet.' });
    return false;
  }
  const rawBuild = (payload.build && typeof payload.build === 'object'
    ? payload.build
    : {}) as Partial<CarBuildPayload>;
  const build: CarBuildPayload = {
    vehicleId: typeof rawBuild.vehicleId === 'string' ? rawBuild.vehicleId : 'gt-strada',
    wheelId: typeof rawBuild.wheelId === 'string' ? rawBuild.wheelId : 'sport',
    spoilerId: typeof rawBuild.spoilerId === 'string' ? rawBuild.spoilerId : 'standard',
    gliderId: typeof rawBuild.gliderId === 'string' ? rawBuild.gliderId : 'delta',
    paintId: typeof rawBuild.paintId === 'string' ? rawBuild.paintId : 'crimson',
    engineId: typeof rawBuild.engineId === 'string' ? rawBuild.engineId : 'atmo-16',
    batteryId: typeof rawBuild.batteryId === 'string' ? rawBuild.batteryId : 'std-40',
    suspensionId: typeof rawBuild.suspensionId === 'string' ? rawBuild.suspensionId : 'street',
    brakeId: typeof rawBuild.brakeId === 'string' ? rawBuild.brakeId : 'steel-disc',
  };
  const roomPlayer: RoomPlayer = {
    playerId,
    name: sanitizeName(payload.name),
    driverId: typeof payload.driverId === 'string' ? payload.driverId : 'leo',
    build,
    paintHex: buildPaintHex(build.paintId),
    slotIndex: room.players.size,
    connected: true,
    ws,
    lastState: null,
  };
  room.players.set(playerId, roomPlayer);
  const meta = socketMeta.get(ws);
  if (meta) meta.roomCode = room.code;

  safeSend(ws, { type: 'room:joined', playerId, room: serializeRoomState(room) });
  broadcast(room, { type: 'room:state', room: serializeRoomState(room) }, playerId);

  // Full lobby! Start immediately without waiting for the 20s timeout
  if (room.players.size >= room.racerCount) {
    startRoomRace(room);
  }
  return true;
}

async function startServer() {
  const app = express();
  app.use(express.json());

  app.get('/health', (_req, res) => {
    res.status(200).json({ ok: true });
  });

  // CORS pour l'API quand le front est sur un autre domaine.
  app.use('/api', (req, res, next) => {
    const origin = req.headers.origin;
    if (origin && isOriginAllowed(origin)) {
      res.setHeader('Access-Control-Allow-Origin', origin);
      res.setHeader('Vary', 'Origin');
      res.setHeader('Access-Control-Allow-Methods', 'GET,POST,OPTIONS');
      res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
    }
    if (req.method === 'OPTIONS') {
      res.sendStatus(204);
      return;
    }
    next();
  });

  app.get('/api/multiplayer/rooms', (_req, res) => {
    const publicRooms = Array.from(rooms.values())
      .filter((r) => r.isPublic && r.status === 'waiting')
      .map((r) => serializeRoomState(r));
    res.json({ rooms: publicRooms });
  });

  const server = http.createServer(app);
  const wss = new WebSocketServer({
    server,
    path: '/ws',
    verifyClient: (info: { origin: string; req: http.IncomingMessage }) => {
      const ok = isOriginAllowed(info.origin || info.req.headers.origin);
      if (!ok) console.warn(`WebSocket refusé : origine non autorisée (${info.origin || 'aucune'})`);
      return ok;
    },
  });

  wss.on('connection', (ws) => {
    const playerId = generateId('p');
    socketMeta.set(ws, { playerId, roomCode: null });
    safeSend(ws, { type: 'welcome', playerId });

    ws.on('message', (raw) => {
      let msg: Record<string, unknown>;
      try {
        msg = JSON.parse(String(raw)) as Record<string, unknown>;
      } catch {
        return;
      }
      const meta = socketMeta.get(ws);
      if (!meta) return;

      const type = String(msg.type ?? '');

      if (type === 'matchmake:public') {
        leaveCurrentRoom(ws);
        const trackId = typeof msg.trackId === 'string' ? msg.trackId : 'cote-dazur';
        const racerCount = Math.max(2, Math.min(12, Number(msg.racerCount) || 6));
        const laps = Math.max(1, Math.min(10, Number(msg.laps) || 3));
        const distanceId = typeof msg.distanceId === 'string' ? msg.distanceId : 'standard';
        const difficultyId = typeof msg.difficultyId === 'string' ? msg.difficultyId : 'normal';

        // Prefer a waiting public room on the same track with open space
        let targetRoom: Room | null = null;
        for (const r of rooms.values()) {
          if (r.isPublic && r.status === 'waiting' && r.players.size < r.racerCount) {
            if (r.trackId === trackId) {
              targetRoom = r;
              break;
            }
            if (!targetRoom) targetRoom = r;
          }
        }
        if (!targetRoom) {
          targetRoom = createRoom({
            isPublic: true,
            hostPlayerId: meta.playerId,
            trackId,
            laps,
            racerCount,
            distanceId,
            difficultyId,
          });
        }
        addPlayerToRoom(ws, targetRoom, meta.playerId, msg);
        return;
      }

      if (type === 'room:create') {
        leaveCurrentRoom(ws);
        const room = createRoom({
          isPublic: false,
          hostPlayerId: meta.playerId,
          trackId: typeof msg.trackId === 'string' ? msg.trackId : 'cote-dazur',
          laps: Number(msg.laps) || 3,
          racerCount: Number(msg.racerCount) || 6,
          distanceId: typeof msg.distanceId === 'string' ? msg.distanceId : 'standard',
          difficultyId: typeof msg.difficultyId === 'string' ? msg.difficultyId : 'normal',
        });
        addPlayerToRoom(ws, room, meta.playerId, msg);
        return;
      }

      if (type === 'room:join') {
        leaveCurrentRoom(ws);
        const code = typeof msg.code === 'string' ? msg.code.trim().toUpperCase() : '';
        const room = rooms.get(code);
        if (!room) {
          safeSend(ws, { type: 'error', message: `Salon "${code}" introuvable.` });
          return;
        }
        addPlayerToRoom(ws, room, meta.playerId, msg);
        return;
      }

      if (type === 'room:start_now') {
        if (!meta.roomCode) return;
        const room = rooms.get(meta.roomCode);
        if (!room || room.status !== 'waiting') return;
        if (room.hostPlayerId !== meta.playerId) return;
        startRoomRace(room);
        return;
      }

      if (type === 'room:leave') {
        leaveCurrentRoom(ws);
        return;
      }

      if (type === 'player:state') {
        if (!meta.roomCode) return;
        const room = rooms.get(meta.roomCode);
        if (!room || room.status !== 'racing') return;
        const player = room.players.get(meta.playerId);
        if (!player) return;
        const s = msg.state as Partial<RemoteRaceState> | undefined;
        if (!s || typeof s.x !== 'number' || typeof s.z !== 'number') return;
        player.lastState = {
          playerId: meta.playerId,
          x: Number(s.x) || 0,
          y: Number(s.y) || 0,
          z: Number(s.z) || 0,
          yaw: Number(s.yaw) || 0,
          speed: Number(s.speed) || 0,
          steerAngle: Number(s.steerAngle) || 0,
          lap: Math.max(1, Number(s.lap) || 1),
          t: Number(s.t) || 0,
          progressTotal: Number(s.progressTotal) || 0,
          gliding: Boolean(s.gliding),
          drifting: Boolean(s.drifting),
          driftLevel: Number(s.driftLevel) || 0,
          boostActive: Boolean(s.boostActive),
          rocketActive: Boolean(s.rocketActive),
          shieldActive: Boolean(s.shieldActive),
          starActive: Boolean(s.starActive),
          freezeActive: Boolean(s.freezeActive),
          spinoutActive: Boolean(s.spinoutActive),
          finished: Boolean(s.finished),
          finishTimeMs: Number(s.finishTimeMs) || 0,
        };
        return;
      }

      if (type === 'item:hit') {
        if (!meta.roomCode) return;
        const room = rooms.get(meta.roomCode);
        if (!room || room.status !== 'racing') return;
        const targetPlayerId = typeof msg.targetPlayerId === 'string' ? msg.targetPlayerId : null;
        const label = typeof msg.label === 'string' ? msg.label.slice(0, 40) : 'Touché !';
        const severity = Number(msg.severity) || 1.0;
        if (targetPlayerId) {
          const target = room.players.get(targetPlayerId);
          if (target) {
            safeSend(target.ws, { type: 'race:hit', fromPlayerId: meta.playerId, label, severity });
          }
        } else {
          broadcast(room, { type: 'race:hit', fromPlayerId: meta.playerId, label, severity }, meta.playerId);
        }
        return;
      }

      if (type === 'ping') {
        safeSend(ws, { type: 'pong' });
      }
    });

    ws.on('close', () => {
      leaveCurrentRoom(ws);
    });
  });

  const distPath = path.resolve(__dirname, 'dist');
  const isProd = IS_PRODUCTION && fs.existsSync(distPath);

  if (API_ONLY) {
    // Pas de front servi : seulement /health, /api et /ws.
    app.get('/', (_req, res) => {
      res.status(200).send('Veloce GP multiplayer server');
    });
  } else if (!isProd) {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    app.use(express.static(distPath));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(distPath, 'index.html'));
    });
  }

  server.listen(PORT, '0.0.0.0', () => {
    console.log(`Veloce GP server running on http://0.0.0.0:${PORT} (API_ONLY=${API_ONLY}, origines autorisées: ${ALLOWED_ORIGINS.join(', ') || 'aucune liste'})`);
  });
}

startServer().catch((err) => {
  console.error('Failed to start server:', err);
  process.exit(1);
});
