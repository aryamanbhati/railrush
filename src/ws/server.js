const http = require('http');
const { WebSocketServer } = require('ws');
const Redis = require('ioredis');
const scripts = require('../redis/scripts');
const { redis: redisCfg } = require('../config');
const logger = require('../logger');

// Client protocol:
//   -> { type: "subscribe", eventId, userId }
//   <- { type: "position", eventId, rank, availableSeats }
//   <- { type: "promoted", eventId, userId, heldUntil? }
//
// The server subscribes to Redis pub/sub channel `queue-updates:{eventId}`
// which the sweeper/worker publish to on every state change worth pushing.
function build() {
  const server = http.createServer((_req, res) => {
    res.writeHead(200); res.end('ws:ok');
  });
  const wss = new WebSocketServer({ server });
  const sub = new Redis(redisCfg.url);
  const clients = new Map(); // ws -> { eventId, userId }
  const byEvent = new Map(); // eventId -> Set<ws>

  wss.on('connection', (ws) => {
    ws.on('message', async (buf) => {
      let msg;
      try { msg = JSON.parse(buf.toString()); } catch { return; }
      if (msg.type === 'subscribe' && msg.eventId && msg.userId) {
        clients.set(ws, { eventId: String(msg.eventId), userId: String(msg.userId) });
        if (!byEvent.has(String(msg.eventId))) {
          byEvent.set(String(msg.eventId), new Set());
          await sub.subscribe(`queue-updates:${msg.eventId}`);
        }
        byEvent.get(String(msg.eventId)).add(ws);
        await pushPosition(ws);
      }
    });
    ws.on('close', () => {
      const meta = clients.get(ws);
      if (meta && byEvent.has(meta.eventId)) {
        byEvent.get(meta.eventId).delete(ws);
      }
      clients.delete(ws);
    });
  });

  sub.on('message', async (channel, _payload) => {
    const eventId = channel.split(':')[1];
    const set = byEvent.get(eventId);
    if (!set) return;
    for (const ws of set) {
      pushPosition(ws).catch((err) => logger.error({ err }, 'pushPosition failed'));
    }
  });

  async function pushPosition(ws) {
    const meta = clients.get(ws);
    if (!meta) return;
    const [rank, availableSeats] = await Promise.all([
      scripts.queueRank(meta.eventId, meta.userId),
      scripts.availableSeats(meta.eventId),
    ]);
    if (ws.readyState !== ws.OPEN) return;
    ws.send(JSON.stringify({
      type: rank == null && availableSeats > 0 ? 'ready' : 'position',
      eventId: meta.eventId,
      userId: meta.userId,
      rank,
      availableSeats,
    }));
  }

  return { server, wss, sub };
}

async function start(port) {
  const { server, sub } = build();
  await new Promise((resolve) => server.listen(port, resolve));
  logger.info({ port }, 'websocket server listening');
  return { server, sub };
}

module.exports = { build, start };
