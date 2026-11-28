/**
 * Fair-queue behaviour: when a hold expires the earliest queued user is
 * promoted (FIFO by arrival timestamp), and available_seats increments
 * only when the queue is empty.
 */

const scripts = require('../src/redis/scripts');
const bookingService = require('../src/services/bookingService');
const redis = require('../src/redis/client');
const pool = require('../src/db/pool');
const { resetEvent, cleanup } = require('./helpers');

jest.mock('../src/kafka/producer', () => ({
  publish: jest.fn().mockResolvedValue(undefined),
  connect: jest.fn().mockResolvedValue(undefined),
  disconnect: jest.fn().mockResolvedValue(undefined),
}));

beforeAll(async () => {
  await scripts.loadScripts();
});

afterAll(async () => {
  await cleanup();
});

test('queue advances FIFO when a hold expires', async () => {
  const eventId = await resetEvent('queue-fifo', 2);

  // First 2 users take the seats.
  const r1 = await bookingService.handleBookingRequest({
    requestId: `${eventId}-a`, userId: 'alice', eventId,
  });
  const r2 = await bookingService.handleBookingRequest({
    requestId: `${eventId}-b`, userId: 'bob', eventId,
  });
  expect(r1.status).toBe('HELD');
  expect(r2.status).toBe('HELD');

  // Next 3 users are queued in arrival order.
  await bookingService.handleBookingRequest({
    requestId: `${eventId}-c`, userId: 'carol', eventId,
  });
  await bookingService.handleBookingRequest({
    requestId: `${eventId}-d`, userId: 'dave', eventId,
  });
  await bookingService.handleBookingRequest({
    requestId: `${eventId}-e`, userId: 'erin', eventId,
  });

  expect(await scripts.queueRank(eventId, 'carol')).toBe(1);
  expect(await scripts.queueRank(eventId, 'dave')).toBe(2);
  expect(await scripts.queueRank(eventId, 'erin')).toBe(3);

  // Simulate Alice's hold expiring: release her seat.
  const promoted = await scripts.releaseAndPromote(eventId, 1);
  expect(promoted).toEqual(['carol']);

  // Carol is out of the queue; Dave moves up.
  expect(await scripts.queueRank(eventId, 'carol')).toBeNull();
  expect(await scripts.queueRank(eventId, 'dave')).toBe(1);
  expect(await scripts.queueRank(eventId, 'erin')).toBe(2);

  // Available count stays 0 because the seat went to the queue head.
  expect(await scripts.availableSeats(eventId)).toBe(0);
});

test('available_seats increments when queue is empty', async () => {
  const eventId = await resetEvent('queue-empty', 1);
  const r = await bookingService.handleBookingRequest({
    requestId: `${eventId}-only`, userId: 'solo', eventId,
  });
  expect(r.status).toBe('HELD');
  expect(await scripts.availableSeats(eventId)).toBe(0);

  const promoted = await scripts.releaseAndPromote(eventId, 1);
  expect(promoted).toEqual([]);
  expect(await scripts.availableSeats(eventId)).toBe(1);
});

test('confirming a held booking marks the seat BOOKED and clears the hold key', async () => {
  const eventId = await resetEvent('confirm-flow', 1);
  const r = await bookingService.handleBookingRequest({
    requestId: `${eventId}-x`, userId: 'xyz', eventId,
  });
  expect(r.status).toBe('HELD');

  const confirm = await bookingService.confirmBooking(`${eventId}-x`);
  expect(confirm.ok).toBe(true);

  const { rows } = await pool.query(
    `SELECT status FROM seats WHERE id = $1`, [confirm.seatId],
  );
  expect(rows[0].status).toBe('BOOKED');

  const hold = await redis.get(`hold:${eventId}:${confirm.seatId}`);
  expect(hold).toBeNull();
});
