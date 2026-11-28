const WebSocket = require('ws');
const scripts = require('../src/redis/scripts');
const redis = require('../src/redis/client');
const bookingService = require('../src/services/bookingService');
const { build } = require('../src/ws/server');
const { resetEvent, cleanup } = require('./helpers');

jest.mock('../src/kafka/producer', () => ({
  publish: jest.fn().mockResolvedValue(undefined),
  connect: jest.fn().mockResolvedValue(undefined),
  disconnect: jest.fn().mockResolvedValue(undefined),
}));

let httpServer;
let sub;

beforeAll(async () => {
  await scripts.loadScripts();
  const built = build();
  httpServer = built.server;
  sub = built.sub;
  await new Promise((r) => httpServer.listen(0, r));
});

afterAll(async () => {
  await new Promise((r) => httpServer.close(r));
  await sub.quit().catch(() => {});
  await cleanup();
});

function connectClient(port, eventId, userId) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(`ws://localhost:${port}`);
    const messages = [];
    ws.on('open', () => ws.send(JSON.stringify({ type: 'subscribe', eventId, userId })));
    ws.on('message', (buf) => messages.push(JSON.parse(buf.toString())));
    ws.on('error', reject);
    ws.once('message', () => resolve({ ws, messages }));
  });
}

test('client receives live queue position update as holds expire', async () => {
  const eventId = await resetEvent('ws-live', 1);
  const port = httpServer.address().port;

  // Occupy the one seat, queue two waiters.
  await bookingService.handleBookingRequest({
    requestId: `${eventId}-a`, userId: 'alice', eventId,
  });
  await bookingService.handleBookingRequest({
    requestId: `${eventId}-b`, userId: 'bob', eventId,
  });
  await bookingService.handleBookingRequest({
    requestId: `${eventId}-c`, userId: 'carol', eventId,
  });

  const carol = await connectClient(port, eventId, 'carol');
  expect(carol.messages[0].rank).toBe(2);

  // Alice's hold expires → Bob is promoted, Carol advances to rank 1.
  await scripts.releaseAndPromote(eventId, 1);
  await redis.publish(`queue-updates:${eventId}`, JSON.stringify({ evt: 'promote' }));

  await new Promise((r) => setTimeout(r, 200));
  carol.ws.close();

  const ranks = carol.messages.map((m) => m.rank);
  expect(ranks).toContain(1);
});
