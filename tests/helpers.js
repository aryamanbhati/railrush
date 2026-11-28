const pool = require('../src/db/pool');
const redis = require('../src/redis/client');

async function resetEvent(name = 'test event', totalSeats = 10) {
  // Fresh event on every test to keep runs isolated.
  const { rows } = await pool.query(
    `INSERT INTO events (name, total_seats) VALUES ($1, $2) RETURNING id`,
    [name, totalSeats],
  );
  const eventId = rows[0].id;
  const values = [];
  const placeholders = [];
  for (let i = 1; i <= totalSeats; i += 1) {
    placeholders.push(`($1, ${i}, 'AVAILABLE')`);
  }
  await pool.query(
    `INSERT INTO seats (event_id, seat_no, status) VALUES ${placeholders.join(',')}`,
    [eventId],
  );
  await redis.set(`available_seats:${eventId}`, totalSeats);
  await redis.del(`queue:${eventId}`);
  return eventId;
}

async function cleanup() {
  await pool.end().catch(() => {});
  await redis.quit().catch(() => {});
}

module.exports = { resetEvent, cleanup };
