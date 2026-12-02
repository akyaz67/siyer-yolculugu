import express from 'express';
import http from 'http';
import crypto from 'crypto';
import path from 'path';
import { fileURLToPath } from 'url';
import { WebSocketServer, WebSocket } from 'ws';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const app = express();
app.disable('x-powered-by');
const PORT = Number(process.env.PORT) || 3000;

app.use(express.static(__dirname));

app.use((req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server, maxPayload: 16 * 1024 });

const GROUP_IDS = ['group1', 'group2', 'group3'];
const TOPICS_DATA = {
  mekke: {
    title: "Mekke'den Bir Hayat",
    tasks: [
      { correctIndex: 1, keyword: 'MEKKE' },
      { correctIndex: 2, keyword: 'EL-EMİN' },
      { correctIndex: 2, keyword: 'ADALET' },
      { correctIndex: 2, keyword: 'FERASET' }
    ]
  },
  vahiy: {
    title: 'İlk Vahiy ve Mücadele',
    tasks: [
      { correctIndex: 1, keyword: 'HİRA' },
      { correctIndex: 0, keyword: 'ERKAM' },
      { correctIndex: 0, keyword: 'RAHMET' },
      { correctIndex: 0, keyword: 'SEBAT' }
    ]
  },
  hicret: {
    title: 'Hicret ve Medine',
    tasks: [
      { correctIndex: 1, keyword: 'MUÂHÂT' },
      { correctIndex: 1, keyword: 'SUFFE' },
      { correctIndex: 1, keyword: 'SÖZLEŞME' },
      { correctIndex: 0, keyword: 'EŞİTLİK' }
    ]
  }
};

const rooms = new Map();

function createDefaultGroups() {
  const groups = {};
  for (const id of GROUP_IDS) {
    groups[id] = {
      score: 0,
      customName: null,
      claimedBy: null,
      online: false,
      pendingApproval: null,
      progress: {
        mekke: { completedTasks: 0, chestOpened: false },
        vahiy: { completedTasks: 0, chestOpened: false },
        hicret: { completedTasks: 0, chestOpened: false }
      }
    };
  }
  return groups;
}

function sanitizeTeamName(name) {
  if (typeof name !== 'string') return '';
  return name
    .replace(/[\u0000-\u001F\u007F<>]/g, '')
    .replace(/\s+/g, ' ')
    .trim()
    .slice(0, 28);
}

function isValidRoomId(roomId) {
  return typeof roomId === 'string' && /^[a-zA-Z0-9_-]{3,32}$/.test(roomId);
}

function isValidGroupId(groupId) {
  return typeof groupId === 'string' && GROUP_IDS.includes(groupId);
}

function isValidTopicId(topicId) {
  return typeof topicId === 'string' && Object.prototype.hasOwnProperty.call(TOPICS_DATA, topicId);
}

function verifyHostToken(room, providedToken) {
  if (typeof providedToken !== 'string' || !room?.hostToken) return false;
  const a = Buffer.from(room.hostToken, 'utf8');
  const b = Buffer.from(providedToken, 'utf8');
  if (a.length !== b.length) return false;
  return crypto.timingSafeEqual(a, b);
}

function sanitizeRoomState(room) {
  const connectedClients = [];
  for (const meta of room.clientSockets.values()) {
    connectedClients.push({
      clientId: meta.clientId,
      teamName: meta.teamName || null,
      groupId: meta.groupId || null
    });
  }
  return {
    roomId: room.roomId,
    started: room.started,
    requireApproval: room.requireApproval,
    connectedCount: room.clientSockets.size,
    connectedClients,
    groups: room.groups
  };
}

function sendJson(ws, payload) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function broadcastToRoom(room, payload) {
  const msg = JSON.stringify(payload);
  for (const ws of room.hostSockets) {
    if (ws.readyState === WebSocket.OPEN) ws.send(msg);
  }
  for (const ws of room.clientSockets.keys()) {
    if (ws.readyState === WebSocket.OPEN) ws.send(msg);
  }
}

function refreshGroupOnlineStatuses(room) {
  for (const gId of GROUP_IDS) {
    let anyOnline = false;
    for (const meta of room.clientSockets.values()) {
      if (meta.groupId === gId) {
        anyOnline = true;
        break;
      }
    }
    room.groups[gId].online = anyOnline;
  }
}

function removeSocketFromCurrentRoom(ws) {
  const meta = ws._meta;
  if (!meta || !meta.roomId) return;
  const room = rooms.get(meta.roomId);
  if (!room) return;

  room.hostSockets.delete(ws);
  room.clientSockets.delete(ws);
  refreshGroupOnlineStatuses(room);
  room.lastActive = Date.now();

  broadcastToRoom(room, {
    type: 'room:state',
    state: sanitizeRoomState(room)
  });

  ws._meta = null;
}

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws._meta = null;

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', (raw) => {
    let data;
    try {
      data = JSON.parse(raw.toString('utf8'));
    } catch {
      sendJson(ws, { type: 'error', message: 'Geçersiz veri formatı.' });
      return;
    }

    if (!data || typeof data !== 'object' || typeof data.type !== 'string') {
      return;
    }

    const { type } = data;

    if (type === 'host:create') {
      removeSocketFromCurrentRoom(ws);

      let room = null;
      if (isValidRoomId(data.roomId) && rooms.has(data.roomId)) {
        const existing = rooms.get(data.roomId);
        if (verifyHostToken(existing, data.hostToken)) {
          room = existing;
        }
      }

      if (!room) {
        const roomId = 'siyer-' + crypto.randomBytes(3).toString('hex');
        const hostToken = crypto.randomBytes(24).toString('hex');
        room = {
          roomId,
          hostToken,
          started: false,
          requireApproval: true,
          groups: createDefaultGroups(),
          hostSockets: new Set(),
          clientSockets: new Map(),
          lastActive: Date.now()
        };
        rooms.set(roomId, room);
      }

      room.lastActive = Date.now();
      room.hostSockets.add(ws);
      ws._meta = { role: 'host', roomId: room.roomId };

      sendJson(ws, {
        type: 'host:created',
        roomId: room.roomId,
        hostToken: room.hostToken,
        state: sanitizeRoomState(room)
      });
      return;
    }

    if (type === 'client:join') {
      const { roomId, clientId, groupId, teamName } = data;
      if (!isValidRoomId(roomId) || !rooms.has(roomId)) {
        sendJson(ws, {
          type: 'error',
          code: 'ROOM_NOT_FOUND',
          message: 'Oda bulunamadı veya oturum sona ermiş olabilir.'
        });
        return;
      }

      removeSocketFromCurrentRoom(ws);
      const room = rooms.get(roomId);
      room.lastActive = Date.now();

      const safeClientId =
        typeof clientId === 'string' && clientId.length > 0 && clientId.length <= 64
          ? clientId
          : crypto.randomBytes(8).toString('hex');
      const validGroup = isValidGroupId(groupId) ? groupId : null;
      const safeTeamName = sanitizeTeamName(teamName) || null;

      room.clientSockets.set(ws, {
        clientId: safeClientId,
        groupId: validGroup,
        teamName: safeTeamName
      });
      ws._meta = { role: 'client', roomId, clientId: safeClientId };

      if (validGroup) {
        room.groups[validGroup].claimedBy = safeClientId;
        if (safeTeamName) {
          room.groups[validGroup].customName = safeTeamName;
        }
      }
      refreshGroupOnlineStatuses(room);

      broadcastToRoom(room, {
        type: 'room:state',
        state: sanitizeRoomState(room)
      });
      return;
    }

    // All other messages require an active room
    const roomId = data.roomId || ws._meta?.roomId;
    if (!isValidRoomId(roomId) || !rooms.has(roomId)) {
      sendJson(ws, {
        type: 'error',
        code: 'ROOM_NOT_FOUND',
        message: 'Oda bulunamadı.'
      });
      return;
    }
    const room = rooms.get(roomId);
    room.lastActive = Date.now();

    // Host-authenticated actions
    if (type.startsWith('host:')) {
      if (!verifyHostToken(room, data.hostToken)) {
        sendJson(ws, { type: 'error', code: 'UNAUTHORIZED', message: 'Yetkisiz ana makine işlemi.' });
        return;
      }

      if (type === 'host:start') {
        room.started = true;
        broadcastToRoom(room, {
          type: 'game:started',
          state: sanitizeRoomState(room)
        });
        return;
      }

      if (type === 'host:toggle_approval') {
        room.requireApproval = Boolean(data.requireApproval);
        const approvedGroups = [];
        if (!room.requireApproval) {
          for (const gId of GROUP_IDS) {
            if (room.groups[gId].pendingApproval) {
              room.groups[gId].pendingApproval = null;
              approvedGroups.push(gId);
            }
          }
        }
        broadcastToRoom(room, {
          type: 'room:state',
          state: sanitizeRoomState(room)
        });
        if (approvedGroups.length > 0) {
          broadcastToRoom(room, {
            type: 'group:approved',
            approvedGroups,
            state: sanitizeRoomState(room)
          });
        }
        return;
      }

      if (type === 'host:approve_group') {
        const { groupId } = data;
        if (!isValidGroupId(groupId)) return;
        room.groups[groupId].pendingApproval = null;
        broadcastToRoom(room, {
          type: 'group:approved',
          approvedGroups: [groupId],
          state: sanitizeRoomState(room)
        });
        return;
      }

      if (type === 'host:approve_all') {
        const approvedGroups = [];
        for (const gId of GROUP_IDS) {
          if (room.groups[gId].pendingApproval) {
            room.groups[gId].pendingApproval = null;
            approvedGroups.push(gId);
          }
        }
        if (approvedGroups.length > 0) {
          broadcastToRoom(room, {
            type: 'group:approved',
            approvedGroups,
            state: sanitizeRoomState(room)
          });
        }
        return;
      }

      if (type === 'host:reset') {
        room.started = false;
        room.groups = createDefaultGroups();
        for (const meta of room.clientSockets.values()) {
          meta.groupId = null;
          meta.teamName = null;
        }
        refreshGroupOnlineStatuses(room);
        broadcastToRoom(room, {
          type: 'room:reset',
          state: sanitizeRoomState(room)
        });
        return;
      }

      return;
    }

    // Client actions
    if (type === 'client:set_name') {
      const safeTeamName = sanitizeTeamName(data.teamName);
      if (!safeTeamName) {
        sendJson(ws, {
          type: 'error',
          message: 'Lütfen geçerli bir grup adı yazın.'
        });
        return;
      }

      const meta = room.clientSockets.get(ws);
      if (meta) {
        meta.teamName = safeTeamName;
        if (meta.groupId && room.groups[meta.groupId]) {
          room.groups[meta.groupId].customName = safeTeamName;
        }
      }

      const state = sanitizeRoomState(room);
      sendJson(ws, {
        type: 'client:name_saved',
        teamName: safeTeamName,
        state
      });
      broadcastToRoom(room, {
        type: 'room:state',
        state
      });
      return;
    }

    if (type === 'client:select_group') {
      const { groupId, teamName } = data;
      if (!isValidGroupId(groupId)) return;

      const meta = room.clientSockets.get(ws);
      const safeTeamName = sanitizeTeamName(teamName);
      if (meta) {
        meta.groupId = groupId;
        if (safeTeamName) {
          meta.teamName = safeTeamName;
        }
        room.groups[groupId].claimedBy = meta.clientId;
        if (meta.teamName) {
          room.groups[groupId].customName = meta.teamName;
        }
      }
      refreshGroupOnlineStatuses(room);

      broadcastToRoom(room, {
        type: 'room:state',
        state: sanitizeRoomState(room)
      });
      return;
    }

    if (type === 'client:submit_answer') {
      const { groupId, topicId, taskIndex, selectedIndex } = data;
      if (
        !isValidGroupId(groupId) ||
        !isValidTopicId(topicId) ||
        !Number.isInteger(taskIndex) ||
        !Number.isInteger(selectedIndex) ||
        taskIndex < 0 ||
        taskIndex > 3 ||
        selectedIndex < 0 ||
        selectedIndex > 3
      ) {
        return;
      }

      const group = room.groups[groupId];
      const topicMeta = TOPICS_DATA[topicId];
      const prog = group.progress[topicId];

      // Prevent bypassing pending approval or double-submitting an already completed door
      if (group.pendingApproval) {
        sendJson(ws, {
          type: 'answer:blocked',
          reason: 'PENDING_APPROVAL',
          state: sanitizeRoomState(room)
        });
        return;
      }

      if (prog.completedTasks !== taskIndex) {
        sendJson(ws, {
          type: 'room:state',
          state: sanitizeRoomState(room)
        });
        return;
      }

      const task = topicMeta.tasks[taskIndex];
      if (selectedIndex !== task.correctIndex) {
        sendJson(ws, {
          type: 'answer:result',
          correct: false,
          topicId,
          taskIndex
        });
        return;
      }

      const earnedPoints = 100 + taskIndex * 25;
      group.score += earnedPoints;
      prog.completedTasks += 1;

      const newCompleted = prog.completedTasks;
      if (room.requireApproval) {
        group.pendingApproval = {
          topicId,
          topicTitle: topicMeta.title,
          solvedDoor: taskIndex + 1,
          nextDoor: newCompleted < 4 ? newCompleted + 1 : null,
          isTopicCompleted: newCompleted >= 4,
          keyword: task.keyword,
          earnedPoints,
          requestedAt: Date.now()
        };
      }

      sendJson(ws, {
        type: 'answer:result',
        correct: true,
        topicId,
        taskIndex,
        earnedPoints,
        pendingApproval: group.pendingApproval,
        state: sanitizeRoomState(room)
      });

      broadcastToRoom(room, {
        type: 'room:state',
        state: sanitizeRoomState(room)
      });
      return;
    }

    if (type === 'client:open_chest') {
      const { groupId, topicId } = data;
      if (!isValidGroupId(groupId) || !isValidTopicId(topicId)) return;

      const group = room.groups[groupId];
      const prog = group.progress[topicId];
      if (group.pendingApproval || prog.completedTasks < 4) return;

      if (!prog.chestOpened) {
        prog.chestOpened = true;
        group.score += 250;
        broadcastToRoom(room, {
          type: 'room:state',
          state: sanitizeRoomState(room)
        });
      }

      sendJson(ws, {
        type: 'chest:opened',
        topicId,
        score: group.score,
        state: sanitizeRoomState(room)
      });
    }
  });

  ws.on('close', () => {
    removeSocketFromCurrentRoom(ws);
  });
});

// Clean up dead sockets and stale rooms
const heartbeatInterval = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }

  const now = Date.now();
  for (const [roomId, room] of rooms.entries()) {
    if (room.hostSockets.size === 0 && room.clientSockets.size === 0 && now - room.lastActive > 6 * 60 * 60 * 1000) {
      rooms.delete(roomId);
    }
  }
}, 30000);

wss.on('close', () => {
  clearInterval(heartbeatInterval);
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Server listening on http://0.0.0.0:${PORT}`);
});
