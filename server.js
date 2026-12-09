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

app.get('/', (req, res) => {
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate');
  res.sendFile(path.join(__dirname, 'index.html'));
});

app.use(express.static(__dirname, { index: false }));

app.use((req, res) => {
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate');
  res.sendFile(path.join(__dirname, 'index.html'));
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server, maxPayload: 16 * 1024 });

const GROUP_IDS = ['group1', 'group2', 'group3'];
const MAX_ACTIVE_CLIENTS = 3;
const VALID_THEMES = ['emerald', 'navy', 'matte', 'classic'];
const GROUP_TOPICS = {
  group1: 'unite1',
  group2: 'unite2',
  group3: 'unite3'
};

const TOPICS_DATA = {
  unite1: {
    title: 'İslam Öncesi Dönem: Hicaz ve Hz. Muhammed',
    tasks: [
      { correctIndex: 2, keyword: 'HİCAZ' },
      { correctIndex: 3, keyword: 'ÇÖL' },
      { correctIndex: 2, keyword: 'EL-EMİN' },
      { correctIndex: 1, keyword: 'İSTİŞARE' },
      { correctIndex: 0, keyword: 'ERDEM' },
      { correctIndex: 2, keyword: 'TOPLUM' },
      { correctIndex: 2, keyword: 'YESRİB' },
      { correctIndex: 1, keyword: 'ASABİYET' },
      { correctIndex: 2, keyword: 'FERASET' }
    ]
  },
  unite2: {
    title: "İslam'ın Doğuşu: Mekke Yılları",
    tasks: [
      { correctIndex: 0, keyword: 'İKRA' },
      { correctIndex: 1, keyword: 'DAVET' },
      { correctIndex: 2, keyword: 'VEFA' },
      { correctIndex: 2, keyword: 'SABIR' },
      { correctIndex: 4, keyword: 'HABEŞİSTAN' },
      { correctIndex: 1, keyword: 'MUALLİM' },
      { correctIndex: 1, keyword: 'TEVHİT' },
      { correctIndex: 2, keyword: 'BİAT' },
      { correctIndex: 1, keyword: 'HİCRET' }
    ]
  },
  unite3: {
    title: "İslam'ın Yayılışı: Medine Yılları",
    tasks: [
      { correctIndex: 0, keyword: 'SUFFE' },
      { correctIndex: 1, keyword: 'KARDEŞLİK' },
      { correctIndex: 1, keyword: 'GAZVE' },
      { correctIndex: 3, keyword: 'BEDİR' },
      { correctIndex: 1, keyword: 'HENDEK' },
      { correctIndex: 2, keyword: 'RIDVAN' },
      { correctIndex: 2, keyword: 'VESİKA' },
      { correctIndex: 1, keyword: 'BARIŞ' },
      { correctIndex: 1, keyword: 'VEDA' }
    ]
  }
};

const WRONG_PENALTY = 50;
const CHEST_BONUS = 100;

function getDoorPoints(taskIndex) {
  if (taskIndex < 3) return 50;
  if (taskIndex < 6) return 100;
  return 150;
}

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
        unite1: { completedTasks: 0, chestOpened: false, results: [] },
        unite2: { completedTasks: 0, chestOpened: false, results: [] },
        unite3: { completedTasks: 0, chestOpened: false, results: [] }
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

function isValidTheme(theme) {
  return typeof theme === 'string' && VALID_THEMES.includes(theme);
}

function verifyHostToken(room, providedToken) {
  if (typeof providedToken !== 'string' || !room?.hostToken) return false;
  const a = Buffer.from(room.hostToken, 'utf8');
  const b = Buffer.from(providedToken, 'utf8');
  if (a.length !== b.length) return false;
  return crypto.timingSafeEqual(a, b);
}

const DEFAULT_GROUP_NAMES = {
  group1: '1. Grup (Mekke Muhafızları)',
  group2: '2. Grup (Medine Mücahitleri)',
  group3: '3. Grup (Suffe Talebeleri)'
};

function isValidGroupOrder(order) {
  if (!Array.isArray(order) || order.length !== GROUP_IDS.length) return false;
  const set = new Set(order);
  if (set.size !== GROUP_IDS.length) return false;
  return GROUP_IDS.every((id) => set.has(id));
}

function getRoomGroupOrder(room) {
  return isValidGroupOrder(room?.groupOrder) ? room.groupOrder : GROUP_IDS;
}

function syncClientOrder(room) {
  const activeIds = [];
  for (const meta of room.clientSockets.values()) {
    if (meta.clientId && !activeIds.includes(meta.clientId)) {
      activeIds.push(meta.clientId);
    }
  }
  const existing = Array.isArray(room.clientOrder) ? room.clientOrder : [];
  const next = existing.filter((id) => activeIds.includes(id));
  for (const id of activeIds) {
    if (!next.includes(id)) next.push(id);
  }
  room.clientOrder = next;
  return next;
}

function syncGroupOrderFromClientOrder(room) {
  if (room.groupOrderManuallySet) return;
  const clientOrder = syncClientOrder(room);
  const currentOrder = getRoomGroupOrder(room);
  const claimedInOrder = [];
  for (const cid of clientOrder) {
    for (const gId of currentOrder) {
      if (room.groups[gId]?.claimedBy === cid && !claimedInOrder.includes(gId)) {
        claimedInOrder.push(gId);
      }
    }
  }
  const remaining = currentOrder.filter((gId) => !claimedInOrder.includes(gId));
  room.groupOrder = [...claimedInOrder, ...remaining];
}

function getUnfinishedGroupIds(room) {
  return getRoomGroupOrder(room).filter((id) => {
    const topicId = GROUP_TOPICS[id];
    const prog = room.groups[id]?.progress?.[topicId];
    return (prog?.completedTasks || 0) < 9;
  });
}

function getEligibleTurnGroups(room) {
  const unfinished = getUnfinishedGroupIds(room);
  const anyOnline = getRoomGroupOrder(room).some((id) => room.groups[id]?.online);
  if (anyOnline) {
    return unfinished.filter((id) => room.groups[id]?.online);
  }
  return [];
}

function findNextTurnGroupId(room, afterGroupId = null) {
  const order = getRoomGroupOrder(room);
  const eligible = getEligibleTurnGroups(room);
  if (eligible.length === 0) return null;
  if (!afterGroupId) return eligible[0];
  const startIdx = order.indexOf(afterGroupId);
  if (startIdx === -1) return eligible[0];
  for (let offset = 1; offset <= order.length; offset++) {
    const candidate = order[(startIdx + offset) % order.length];
    if (eligible.includes(candidate)) {
      return candidate;
    }
  }
  return eligible[0];
}

function sanitizeRoomState(room) {
  const clientOrder = syncClientOrder(room);
  const clientMap = new Map();
  for (const meta of room.clientSockets.values()) {
    clientMap.set(meta.clientId, {
      clientId: meta.clientId,
      teamName: meta.teamName || null,
      groupId: meta.groupId || null
    });
  }
  const connectedClients = [];
  for (const cid of clientOrder) {
    if (clientMap.has(cid)) {
      connectedClients.push(clientMap.get(cid));
    }
  }
  return {
    roomId: room.roomId,
    started: room.started,
    questionsUnlocked: Boolean(room.questionsUnlocked),
    requireApproval: room.requireApproval,
    theme: room.theme || 'emerald',
    groupOrder: [...getRoomGroupOrder(room)],
    currentTurnGroupId: room.currentTurnGroupId || null,
    turnNumber: room.turnNumber || 1,
    lastTurnEvent: room.lastTurnEvent || null,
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

function getClaimedGroupsCount(room) {
  let count = 0;
  for (const gId of GROUP_IDS) {
    if (room.groups[gId]?.online || room.groups[gId]?.claimedBy) {
      count += 1;
    }
  }
  return count;
}

function syncQuestionsUnlock(room, forceUnlock = false) {
  if (!room.started || room.questionsUnlocked) return false;
  const claimedCount = getClaimedGroupsCount(room);
  if (forceUnlock ? claimedCount > 0 : claimedCount >= GROUP_IDS.length) {
    room.questionsUnlocked = true;
    room.currentTurnGroupId = findNextTurnGroupId(room, null);
    return true;
  }
  return false;
}

function isGroupClaimedByOther(room, groupId, clientId = null) {
  const gData = room.groups[groupId];
  if (!gData) return false;
  if (gData.claimedBy && gData.claimedBy !== clientId) {
    return true;
  }
  for (const meta of room.clientSockets.values()) {
    if (meta.groupId === groupId && meta.clientId !== clientId) {
      return true;
    }
  }
  return false;
}

function assignGroupToClient(room, clientMeta, requestedGroupId, teamName = null) {
  const safeTeamName = sanitizeTeamName(teamName);
  if (safeTeamName) {
    clientMeta.teamName = safeTeamName;
  }

  // If this client already owns a valid group, keep them locked to their single assigned topic
  if (clientMeta.groupId && isValidGroupId(clientMeta.groupId)) {
    const existingGroup = room.groups[clientMeta.groupId];
    if (existingGroup && (!existingGroup.claimedBy || existingGroup.claimedBy === clientMeta.clientId)) {
      existingGroup.claimedBy = clientMeta.clientId;
      if (clientMeta.teamName) {
        existingGroup.customName = clientMeta.teamName;
      }
      return {
        assignedGroupId: clientMeta.groupId,
        autoReassigned: clientMeta.groupId !== requestedGroupId
      };
    }
  }

  let assignedGroupId = null;
  let autoReassigned = false;

  if (isValidGroupId(requestedGroupId) && !isGroupClaimedByOther(room, requestedGroupId, clientMeta.clientId)) {
    assignedGroupId = requestedGroupId;
  } else {
    const searchOrder = getRoomGroupOrder(room);
    for (const candidateId of searchOrder) {
      if (!isGroupClaimedByOther(room, candidateId, clientMeta.clientId)) {
        assignedGroupId = candidateId;
        autoReassigned = true;
        break;
      }
    }
  }

  if (!assignedGroupId) {
    return { assignedGroupId: null, autoReassigned: false };
  }

  clientMeta.groupId = assignedGroupId;
  const targetGroup = room.groups[assignedGroupId];
  targetGroup.claimedBy = clientMeta.clientId;
  if (clientMeta.teamName) {
    targetGroup.customName = clientMeta.teamName;
  }
  return { assignedGroupId, autoReassigned };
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
          questionsUnlocked: false,
          requireApproval: false,
          theme: isValidTheme(data.theme) ? data.theme : 'emerald',
          groupOrder: [...GROUP_IDS],
          groupOrderManuallySet: false,
          clientOrder: [],
          currentTurnGroupId: null,
          turnNumber: 1,
          lastTurnEvent: null,
          groups: createDefaultGroups(),
          hostSockets: new Set(),
          clientSockets: new Map(),
          lastActive: Date.now()
        };
        rooms.set(roomId, room);
      } else if (isValidTheme(data.theme)) {
        room.theme = data.theme;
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

      // Remove stale socket entries if the same clientId is reconnecting
      for (const [existingWs, existingMeta] of room.clientSockets.entries()) {
        if (existingWs !== ws && existingMeta.clientId === safeClientId) {
          existingWs._meta = null;
          room.clientSockets.delete(existingWs);
          try {
            existingWs.close(4001, 'REPLACED');
          } catch {}
        }
      }

      if (room.clientSockets.size >= MAX_ACTIVE_CLIENTS) {
        sendJson(ws, {
          type: 'error',
          code: 'ROOM_FULL',
          message: 'Oda dolu! Bu odaya en fazla 3 aktif grup/cihaz katılabilir.'
        });
        setTimeout(() => {
          try {
            ws.close(4003, 'ROOM_FULL');
          } catch {}
        }, 150);
        return;
      }

      const requestedGroup = isValidGroupId(groupId) ? groupId : null;
      const safeTeamName = sanitizeTeamName(teamName) || null;
      const validGroup = requestedGroup && !isGroupClaimedByOther(room, requestedGroup, safeClientId)
        ? requestedGroup
        : null;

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
      syncClientOrder(room);
      syncGroupOrderFromClientOrder(room);
      refreshGroupOnlineStatuses(room);
      const justUnlocked = validGroup && room.started ? syncQuestionsUnlock(room, false) : false;
      if (validGroup && room.started && room.questionsUnlocked) {
        const curTurn = room.currentTurnGroupId;
        if (!curTurn || !room.groups[curTurn]?.online || !room.lastTurnEvent) {
          room.currentTurnGroupId = findNextTurnGroupId(room, null);
        }
      }

      const nextState = sanitizeRoomState(room);
      broadcastToRoom(room, {
        type: 'room:state',
        state: nextState
      });
      if (justUnlocked) {
        broadcastToRoom(room, {
          type: 'questions:unlocked',
          state: nextState
        });
      }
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
        if (!syncQuestionsUnlock(room, false)) {
          if (room.questionsUnlocked) {
            if (!room.currentTurnGroupId || !room.groups[room.currentTurnGroupId]?.online) {
              room.currentTurnGroupId = findNextTurnGroupId(room, null);
            }
          } else {
            room.currentTurnGroupId = null;
          }
        }
        broadcastToRoom(room, {
          type: 'game:started',
          state: sanitizeRoomState(room)
        });
        return;
      }

      if (type === 'host:unlock_questions') {
        if (!room.started) room.started = true;
        if (syncQuestionsUnlock(room, true)) {
          const nextState = sanitizeRoomState(room);
          broadcastToRoom(room, {
            type: 'questions:unlocked',
            state: nextState
          });
          broadcastToRoom(room, {
            type: 'room:state',
            state: nextState
          });
        }
        return;
      }

      if (type === 'host:skip_turn') {
        const prevTurn = room.currentTurnGroupId;
        const nextTurn = findNextTurnGroupId(room, prevTurn);
        if (nextTurn) {
          room.currentTurnGroupId = nextTurn;
          room.turnNumber = (room.turnNumber || 1) + 1;
        }
        broadcastToRoom(room, {
          type: 'room:state',
          state: sanitizeRoomState(room)
        });
        return;
      }

      if (type === 'host:set_turn') {
        const { groupId } = data;
        if (!isValidGroupId(groupId)) return;
        const topicId = GROUP_TOPICS[groupId];
        if ((room.groups[groupId]?.progress?.[topicId]?.completedTasks || 0) >= 9) return;
        room.currentTurnGroupId = groupId;
        room.turnNumber = (room.turnNumber || 1) + 1;
        broadcastToRoom(room, {
          type: 'room:state',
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
        room.questionsUnlocked = false;
        room.currentTurnGroupId = null;
        room.turnNumber = 1;
        room.lastTurnEvent = null;
        room.groupOrder = [...GROUP_IDS];
        room.groupOrderManuallySet = false;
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

      if (type === 'host:kick_client') {
        const targetClientId = typeof data.clientId === 'string' && data.clientId ? data.clientId : null;
        const targetGroupId = isValidGroupId(data.groupId) ? data.groupId : null;
        if (!targetClientId && !targetGroupId) return;

        let kickedAny = false;
        for (const [targetWs, meta] of Array.from(room.clientSockets.entries())) {
          const matchesClient = targetClientId && meta.clientId === targetClientId;
          const matchesGroup = targetGroupId && meta.groupId === targetGroupId;
          if (!matchesClient && !matchesGroup) continue;

          kickedAny = true;
          if (meta.groupId && room.groups[meta.groupId]) {
            room.groups[meta.groupId].claimedBy = null;
            room.groups[meta.groupId].customName = null;
            room.groups[meta.groupId].online = false;
          }

          targetWs._meta = null;
          room.clientSockets.delete(targetWs);
          sendJson(targetWs, {
            type: 'client:kicked',
            code: 'KICKED',
            message: 'Ana makine tarafından odadan çıkarıldınız.'
          });
          setTimeout(() => {
            try {
              targetWs.close(4004, 'KICKED');
            } catch {}
          }, 150);
        }

        if (targetGroupId && room.groups[targetGroupId]) {
          room.groups[targetGroupId].claimedBy = null;
          room.groups[targetGroupId].customName = null;
          room.groups[targetGroupId].online = false;
          kickedAny = true;
        }
        if (targetClientId) {
          for (const gId of GROUP_IDS) {
            if (room.groups[gId]?.claimedBy === targetClientId) {
              room.groups[gId].claimedBy = null;
              room.groups[gId].customName = null;
              room.groups[gId].online = false;
              kickedAny = true;
            }
          }
        }

        if (kickedAny) {
          refreshGroupOnlineStatuses(room);
          if (room.started && (!room.currentTurnGroupId || !room.groups[room.currentTurnGroupId]?.online)) {
            room.currentTurnGroupId = findNextTurnGroupId(room, room.currentTurnGroupId);
          }
          broadcastToRoom(room, {
            type: 'room:state',
            state: sanitizeRoomState(room)
          });
        }
        return;
      }

      if (type === 'host:set_theme') {
        if (!isValidTheme(data.theme)) return;
        room.theme = data.theme;
        broadcastToRoom(room, {
          type: 'room:theme',
          theme: room.theme,
          state: sanitizeRoomState(room)
        });
        return;
      }

      if (type === 'host:set_group_order') {
        if (!isValidGroupOrder(data.groupOrder)) return;
        room.groupOrder = [...data.groupOrder];
        room.groupOrderManuallySet = true;
        if (room.started && !room.lastTurnEvent) {
          const firstInOrder = findNextTurnGroupId(room, null);
          if (firstInOrder) {
            room.currentTurnGroupId = firstInOrder;
          }
        }
        broadcastToRoom(room, {
          type: 'room:state',
          state: sanitizeRoomState(room)
        });
        return;
      }

      if (type === 'host:reorder_clients') {
        const current = syncClientOrder(room);
        let nextOrder = null;
        if (Array.isArray(data.clientOrder) && data.clientOrder.length === current.length) {
          const valid = current.every((id) => data.clientOrder.includes(id));
          if (valid) nextOrder = [...data.clientOrder];
        } else if (typeof data.clientId === 'string' && (data.direction === -1 || data.direction === 1)) {
          const idx = current.indexOf(data.clientId);
          const targetIdx = idx + data.direction;
          if (idx !== -1 && targetIdx >= 0 && targetIdx < current.length) {
            nextOrder = [...current];
            [nextOrder[idx], nextOrder[targetIdx]] = [nextOrder[targetIdx], nextOrder[idx]];
          }
        }
        if (!nextOrder) return;
        room.clientOrder = nextOrder;
        syncGroupOrderFromClientOrder(room);
        if (room.started && !room.lastTurnEvent) {
          const firstInOrder = findNextTurnGroupId(room, null);
          if (firstInOrder) {
            room.currentTurnGroupId = firstInOrder;
          }
        }
        broadcastToRoom(room, {
          type: 'room:state',
          state: sanitizeRoomState(room)
        });
        return;
      }

      return;
    }

    // Client actions (must be an accepted client in this room)
    const clientMeta = room.clientSockets.get(ws);
    if (!clientMeta) {
      sendJson(ws, {
        type: 'error',
        code: 'UNAUTHORIZED',
        message: 'Bu işlem için odaya aktif katılım gerekiyor.'
      });
      return;
    }

    if (type === 'client:set_name') {
      const safeTeamName = sanitizeTeamName(data.teamName);
      if (!safeTeamName) {
        sendJson(ws, {
          type: 'error',
          message: 'Lütfen geçerli bir grup adı yazın.'
        });
        return;
      }

      clientMeta.teamName = safeTeamName;
      if (clientMeta.groupId && room.groups[clientMeta.groupId]) {
        room.groups[clientMeta.groupId].customName = safeTeamName;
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

      const { assignedGroupId, autoReassigned } = assignGroupToClient(room, clientMeta, groupId, teamName);
      if (!assignedGroupId) {
        sendJson(ws, {
          type: 'error',
          code: 'ALL_GROUPS_CLAIMED',
          message: 'Tüm konular (3/3) diğer ekipler tarafından seçilmiştir.'
        });
        return;
      }

      refreshGroupOnlineStatuses(room);
      syncGroupOrderFromClientOrder(room);
      const justUnlocked = room.started ? syncQuestionsUnlock(room, false) : false;
      if (room.started && room.questionsUnlocked) {
        const curTurn = room.currentTurnGroupId;
        if (!curTurn || !room.groups[curTurn]?.online || !room.lastTurnEvent) {
          room.currentTurnGroupId = findNextTurnGroupId(room, null);
        }
      }

      const nextState = sanitizeRoomState(room);
      sendJson(ws, {
        type: 'group:assigned',
        groupId: assignedGroupId,
        requestedGroupId: groupId,
        autoReassigned,
        state: nextState
      });
      broadcastToRoom(room, {
        type: 'room:state',
        state: nextState
      });
      if (justUnlocked) {
        broadcastToRoom(room, {
          type: 'questions:unlocked',
          state: nextState
        });
      }
      return;
    }

    if (type === 'client:submit_answer') {
      const { groupId, topicId, taskIndex, selectedIndex } = data;
      if (
        !isValidGroupId(groupId) ||
        !isValidTopicId(topicId) ||
        GROUP_TOPICS[groupId] !== topicId ||
        !Number.isInteger(taskIndex) ||
        !Number.isInteger(selectedIndex) ||
        taskIndex < 0 ||
        taskIndex > 8 ||
        selectedIndex < 0 ||
        selectedIndex > 4
      ) {
        return;
      }

      const group = room.groups[groupId];
      const topicMeta = TOPICS_DATA[topicId];
      const prog = group.progress[topicId];

      if (room.started && !room.questionsUnlocked) {
        sendJson(ws, {
          type: 'answer:blocked',
          reason: 'WAITING_FOR_GROUPS',
          state: sanitizeRoomState(room)
        });
        return;
      }

      // Enforce turn-based lock: only the current turn group may answer
      if (room.started && room.currentTurnGroupId && room.currentTurnGroupId !== groupId) {
        sendJson(ws, {
          type: 'answer:blocked',
          reason: 'NOT_YOUR_TURN',
          currentTurnGroupId: room.currentTurnGroupId,
          state: sanitizeRoomState(room)
        });
        return;
      }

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
      const isCorrect = selectedIndex === task.correctIndex;
      if (!Array.isArray(prog.results)) {
        prog.results = [];
      }

      const deltaPoints = isCorrect ? getDoorPoints(taskIndex) : -WRONG_PENALTY;
      group.score += deltaPoints;
      prog.results.push(isCorrect ? 'correct' : 'wrong');
      prog.completedTasks += 1;

      const newCompleted = prog.completedTasks;
      room.lastTurnEvent = {
        groupId,
        groupName: group.customName || DEFAULT_GROUP_NAMES[groupId] || groupId,
        topicId,
        topicTitle: topicMeta.title,
        taskIndex,
        solvedDoor: taskIndex + 1,
        selectedIndex,
        correctIndex: task.correctIndex,
        isCorrect,
        earnedPoints: deltaPoints,
        keyword: isCorrect ? task.keyword : null,
        timestamp: Date.now()
      };

      if (room.requireApproval) {
        group.pendingApproval = {
          topicId,
          topicTitle: topicMeta.title,
          solvedDoor: taskIndex + 1,
          nextDoor: newCompleted < 9 ? newCompleted + 1 : null,
          isTopicCompleted: newCompleted >= 9,
          isCorrect,
          correctIndex: task.correctIndex,
          keyword: isCorrect ? task.keyword : null,
          earnedPoints: deltaPoints,
          requestedAt: Date.now()
        };
      }

      // Automatically advance turn to the next active unfinished group
      room.currentTurnGroupId = findNextTurnGroupId(room, groupId);
      room.turnNumber = (room.turnNumber || 1) + 1;

      const nextState = sanitizeRoomState(room);
      sendJson(ws, {
        type: 'answer:result',
        correct: isCorrect,
        topicId,
        taskIndex,
        correctIndex: task.correctIndex,
        earnedPoints: deltaPoints,
        keyword: isCorrect ? task.keyword : null,
        pendingApproval: group.pendingApproval,
        state: nextState
      });

      broadcastToRoom(room, {
        type: 'room:state',
        state: nextState
      });
      return;
    }

    if (type === 'client:open_chest') {
      const { groupId, topicId } = data;
      if (!isValidGroupId(groupId) || !isValidTopicId(topicId) || GROUP_TOPICS[groupId] !== topicId) return;

      const group = room.groups[groupId];
      const prog = group.progress[topicId];
      if (group.pendingApproval || prog.completedTasks < 9) return;

      if (!prog.chestOpened) {
        prog.chestOpened = true;
        group.score += CHEST_BONUS;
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
