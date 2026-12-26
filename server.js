const express = require("express");
const http = require("http");
const path = require("path");
const crypto = require("crypto");
const WebSocket = require("ws");

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

const MAX_STRIKES = 3;
const BAN_DAYS = 3;
const BAN_MS = BAN_DAYS * 24 * 60 * 60 * 1000;

// In-memory stores (use DB in production for persistence)
const strikesByUser = new Map(); // userId -> { count, bannedUntil }
const rooms = new Map(); // roomId -> Set<ws>
const randomQueue = []; // array of { ws, userId, nick }

function getBanStatus(userId) {
  const entry = strikesByUser.get(userId);
  if (!entry) return { banned: false, strikes: 0, bannedUntil: 0 };
  if (entry.bannedUntil && Date.now() < entry.bannedUntil) {
    return { banned: true, strikes: entry.count, bannedUntil: entry.bannedUntil };
  }
  if (entry.bannedUntil && Date.now() >= entry.bannedUntil) {
    entry.bannedUntil = 0;
    entry.count = 0;
  }
  return { banned: false, strikes: entry.count, bannedUntil: 0 };
}

function removeFromQueue(ws) {
  const idx = randomQueue.findIndex((item) => item.ws === ws);
  if (idx !== -1) randomQueue.splice(idx, 1);
}

function leaveRoom(ws) {
  const roomId = ws._roomId;
  if (!roomId || !rooms.has(roomId)) return;
  const peers = rooms.get(roomId);
  peers.delete(ws);
  peers.forEach((client) => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(JSON.stringify({ type: "peer-left" }));
    }
  });
  if (peers.size === 0) rooms.delete(roomId);
  ws._roomId = null;
}

app.get("/api/moderation-status", (req, res) => {
  const userId = String(req.query.userId || "").trim();
  if (!userId) return res.status(400).json({ error: "userId required" });
  res.json(getBanStatus(userId));
});

app.post("/api/report-violation", (req, res) => {
  const { userId, reason } = req.body || {};
  const cleanUser = String(userId || "").trim();
  if (!cleanUser) return res.status(400).json({ error: "userId required" });

  const current = strikesByUser.get(cleanUser) || { count: 0, bannedUntil: 0 };
  if (current.bannedUntil && Date.now() < current.bannedUntil) {
    return res.json({ banned: true, strikes: current.count, bannedUntil: current.bannedUntil });
  }

  current.count += 1;
  if (current.count >= MAX_STRIKES) {
    current.bannedUntil = Date.now() + BAN_MS;
  }
  strikesByUser.set(cleanUser, current);

  res.json({
    banned: current.bannedUntil > Date.now(),
    strikes: current.count,
    maxStrikes: MAX_STRIKES,
    bannedUntil: current.bannedUntil,
    reason: reason || "capture_attempt"
  });
});

wss.on("connection", (ws) => {
  ws.on("message", (raw) => {
    let data;
    try { data = JSON.parse(raw); } catch { return; }

    if (data.type === "join-room") {
      const userId = String(data.userId || "").trim();
      const status = getBanStatus(userId);
      if (status.banned) {
        ws.send(JSON.stringify({ type: "banned", bannedUntil: status.bannedUntil }));
        return;
      }

      leaveRoom(ws);
      removeFromQueue(ws);

      const roomId = String(data.room || "").trim();
      if (!roomId) return;
      if (!rooms.has(roomId)) rooms.set(roomId, new Set());
      const peers = rooms.get(roomId);
      if (peers.size >= 2) {
        ws.send(JSON.stringify({ type: "full" }));
        return;
      }
      peers.add(ws);
      ws._roomId = roomId;
      ws._userId = userId;
      ws.send(JSON.stringify({ type: "joined", mode: "room", room: roomId }));

      peers.forEach((client) => {
        if (client !== ws && client.readyState === WebSocket.OPEN) {
          client.send(JSON.stringify({ type: "peer-joined", meta: { nick: data.nick || "Guest" } }));
        }
      });
      return;
    }

    if (data.type === "find-random") {
      const userId = String(data.userId || "").trim();
      const status = getBanStatus(userId);
      if (status.banned) {
        ws.send(JSON.stringify({ type: "banned", bannedUntil: status.bannedUntil }));
        return;
      }

      leaveRoom(ws);
      removeFromQueue(ws);
      ws._userId = userId;

      while (randomQueue.length && randomQueue[0].ws.readyState !== WebSocket.OPEN) {
        randomQueue.shift();
      }

      if (randomQueue.length > 0) {
        const partner = randomQueue.shift();
        const roomId = "rnd_" + crypto.randomBytes(6).toString("hex");
        const set = new Set([partner.ws, ws]);
        rooms.set(roomId, set);
        partner.ws._roomId = roomId;
        ws._roomId = roomId;

        partner.ws.send(JSON.stringify({ type: "matched", room: roomId, initiator: true, peerNick: data.nick || "Stranger" }));
        ws.send(JSON.stringify({ type: "matched", room: roomId, initiator: false, peerNick: partner.nick || "Stranger" }));
      } else {
        randomQueue.push({ ws, userId, nick: data.nick || "Stranger" });
        ws.send(JSON.stringify({ type: "waiting-random" }));
      }
      return;
    }

    if (data.type === "leave") {
      leaveRoom(ws);
      removeFromQueue(ws);
      return;
    }

    const roomId = ws._roomId;
    if (roomId && rooms.has(roomId)) {
      rooms.get(roomId).forEach((client) => {
        if (client !== ws && client.readyState === WebSocket.OPEN) {
          client.send(JSON.stringify(data));
        }
      });
    }
  });

  ws.on("close", () => {
    leaveRoom(ws);
    removeFromQueue(ws);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, "0.0.0.0", () => {
  console.log(`Video Call Server v4 running on http://0.0.0.0:${PORT}`);
});
