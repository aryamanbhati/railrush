/**
 * The centerpiece test: 1000 concurrent booking requests against 10 seats.
 * Requires docker-compose services (postgres + redis) to be up. Kafka is
 * NOT required — we exercise bookingService.handleBookingRequest directly
 * to isolate the correctness claim from message-bus timing.
 *
 * Repeated N times inside one run to catch flakiness. Set REPEAT env to
 * change the loop count (default 5).
 */

const scripts = require('../src/redis/scripts');
const pool = require('../src/db/pool');
const bookingService = require('../src/services/bookingService');
const producer = require('../src/kafka/producer');
const { resetEvent, cleanup } = require('./helpers');

// Producer.publish is called for confirmed/rejected events. In a pure
// concurrency test we don't want Kafka to be a dependency, so stub it.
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

const REPEAT = parseInt(process.env.REPEAT || '5', 10);
const TOTAL_SEATS = 10;
const CONCURRENT = 1000;

describe('atomic inventory under concurrency', () => {
  test.each(Array.from({ length: REPEAT }, (_, i) => [i + 1]))(
    'run %i: %i concurrent requests → exactly %i seats sold, 0 oversells'.replace(/%i/g, (m) => {
      // placeholder gets replaced automatically by jest
      return m;
    }),
    async (runIdx) => {
      const eventId = await resetEvent(`concurrency-run-${runIdx}`, TOTAL_SEATS);

      const requests = Array.from({ length: CONCURRENT }, (_, i) => ({
        requestId: `${eventId}-${i}`,
        userId: `user-${i}`,
        eventId,
      }));

      const results = await Promise.all(
        requests.map((r) => bookingService.handleBookingRequest(r)),
      );

      const held = results.filter((r) => r.status === 'HELD');
      const queued = results.filter((r) => r.status === 'QUEUED');

      expect(held.length).toBe(TOTAL_SEATS);
      expect(queued.length).toBe(CONCURRENT - TOTAL_SEATS);

      // Redis counter never went negative.
      const remaining = await scripts.availableSeats(eventId);
      expect(remaining).toBe(0);

      // Postgres invariant: exactly TOTAL_SEATS HELD rows for this event,
      // and no seat_id is duplicated across HELD rows.
      const { rows: heldRows } = await pool.query(
        `SELECT seat_id FROM bookings WHERE event_id = $1 AND status = 'HELD'`,
        [eventId],
      );
      expect(heldRows.length).toBe(TOTAL_SEATS);
      const seatIds = heldRows.map((r) => r.seat_id);
      expect(new Set(seatIds).size).toBe(TOTAL_SEATS);

      // Queue length matches rejected count.
      const qlen = await scripts.queueLength(eventId);
      expect(qlen).toBe(CONCURRENT - TOTAL_SEATS);
    },
  );
});
