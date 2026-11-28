const pool = require('../db/pool');
const redis = require('../redis/client');
const scripts = require('../redis/scripts');
const { publish } = require('../kafka/producer');
const topics = require('../kafka/topics');
const { holdTtlSeconds } = require('../config');
const logger = require('../logger');

// Called by the Kafka worker for each booking.requested message.
// Tries the atomic reserve; on success writes a HELD booking row and
// publishes booking.confirmed. On sold-out the user is already in the
// Redis queue (added by the Lua script), so we publish booking.rejected
// with reason=queued and let the WebSocket layer push their live rank.
async function handleBookingRequest({ requestId, userId, eventId }) {
  const result = await scripts.reserveOrQueue(eventId, userId);
  const [ok, tokenOrRemaining, maybeRank] = result;

  if (ok === 1) {
    const seat = await allocateSeat(eventId, userId, requestId);
    if (!seat) {
      // Extremely rare: Redis said yes but Postgres has no AVAILABLE seat.
      // Return the count and reject to keep invariants intact.
      await redis.incr(`available_seats:${eventId}`);
      await publish(topics.BOOKING_REJECTED, eventId, {
        requestId, userId, eventId, reason: 'no_seat_row',
      });
      return { status: 'REJECTED', reason: 'no_seat_row' };
    }
    await publish(topics.BOOKING_CONFIRMED, eventId, {
      requestId, userId, eventId, seatId: seat.id, seatNo: seat.seat_no,
      status: 'HELD', heldUntil: seat.held_until,
    });
    return { status: 'HELD', seat };
  }

  await publish(topics.BOOKING_REJECTED, eventId, {
    requestId, userId, eventId, reason: tokenOrRemaining, rank: maybeRank,
  });
  await redis.publish(`queue-updates:${eventId}`, JSON.stringify({ queued: userId, rank: maybeRank }));
  return { status: 'QUEUED', reason: tokenOrRemaining, rank: maybeRank };
}

async function allocateSeat(eventId, userId, requestId) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    // SKIP LOCKED prevents contention when multiple workers hit Postgres
    // concurrently; each grabs a different AVAILABLE row.
    const { rows: seatRows } = await client.query(
      `SELECT id, seat_no FROM seats
        WHERE event_id = $1 AND status = 'AVAILABLE'
        ORDER BY seat_no
        LIMIT 1
        FOR UPDATE SKIP LOCKED`,
      [eventId],
    );
    if (seatRows.length === 0) {
      await client.query('ROLLBACK');
      return null;
    }
    const seat = seatRows[0];
    const heldUntil = new Date(Date.now() + holdTtlSeconds * 1000);
    await client.query(
      `UPDATE seats SET status = 'HELD' WHERE id = $1`,
      [seat.id],
    );
    await client.query(
      `INSERT INTO bookings (request_id, user_id, event_id, seat_id, status, held_until)
       VALUES ($1, $2, $3, $4, 'HELD', $5)`,
      [requestId, userId, eventId, seat.id, heldUntil],
    );
    await client.query('COMMIT');
    // Mirror the hold to Redis with a TTL so the sweeper can auto-release
    // via keyspace notifications.
    await redis.set(
      `hold:${eventId}:${seat.id}`,
      JSON.stringify({ requestId, userId, seatId: seat.id }),
      'EX',
      holdTtlSeconds,
    );
    return { id: seat.id, seat_no: seat.seat_no, held_until: heldUntil };
  } catch (err) {
    await client.query('ROLLBACK');
    logger.error({ err }, 'allocateSeat failed');
    throw err;
  } finally {
    client.release();
  }
}

async function confirmBooking(requestId) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const { rows } = await client.query(
      `SELECT id, event_id, seat_id, status FROM bookings WHERE request_id = $1 FOR UPDATE`,
      [requestId],
    );
    if (rows.length === 0) {
      await client.query('ROLLBACK');
      return { ok: false, reason: 'not_found' };
    }
    const b = rows[0];
    if (b.status !== 'HELD') {
      await client.query('ROLLBACK');
      return { ok: false, reason: `status_${b.status.toLowerCase()}` };
    }
    await client.query(
      `UPDATE bookings SET status = 'CONFIRMED', updated_at = now() WHERE id = $1`,
      [b.id],
    );
    await client.query(
      `UPDATE seats SET status = 'BOOKED' WHERE id = $1`,
      [b.seat_id],
    );
    await client.query('COMMIT');
    await redis.del(`hold:${b.event_id}:${b.seat_id}`);
    await publish(topics.BOOKING_CONFIRMED, b.event_id, {
      requestId, userId: null, eventId: b.event_id, seatId: b.seat_id, status: 'CONFIRMED',
    });
    return { ok: true, bookingId: b.id, seatId: b.seat_id };
  } catch (err) {
    await client.query('ROLLBACK');
    throw err;
  } finally {
    client.release();
  }
}

async function expireHold(eventId, seatId) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const { rows } = await client.query(
      `SELECT id, request_id FROM bookings
        WHERE seat_id = $1 AND status = 'HELD' FOR UPDATE`,
      [seatId],
    );
    if (rows.length > 0) {
      await client.query(
        `UPDATE bookings SET status = 'EXPIRED', updated_at = now() WHERE id = $1`,
        [rows[0].id],
      );
    }
    await client.query(
      `UPDATE seats SET status = 'AVAILABLE' WHERE id = $1 AND status = 'HELD'`,
      [seatId],
    );
    await client.query('COMMIT');

    // Return the seat to inventory and promote the next queued user (if any).
    const promoted = await scripts.releaseAndPromote(eventId, 1);
    await publish(topics.BOOKING_EXPIRED, eventId, {
      eventId, seatId, promoted,
    });
    // Nudge WS subscribers to re-read their rank.
    await redis.publish(`queue-updates:${eventId}`, JSON.stringify({ seatId, promoted }));
    return { promoted };
  } catch (err) {
    await client.query('ROLLBACK');
    throw err;
  } finally {
    client.release();
  }
}

module.exports = {
  handleBookingRequest,
  allocateSeat,
  confirmBooking,
  expireHold,
};
