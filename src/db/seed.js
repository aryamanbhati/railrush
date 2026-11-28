const pool = require('./pool');
const redis = require('../redis/client');
const logger = require('../logger');

const EVENT_NAME = process.env.SEED_EVENT_NAME || 'Tatkal Demo Sprint';
const TOTAL_SEATS = parseInt(process.env.SEED_TOTAL_SEATS || '10', 10);

async function seed() {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const { rows } = await client.query(
      `INSERT INTO events (name, total_seats) VALUES ($1, $2) RETURNING id`,
      [EVENT_NAME, TOTAL_SEATS],
    );
    const eventId = rows[0].id;

    const values = [];
    const placeholders = [];
    for (let i = 1; i <= TOTAL_SEATS; i += 1) {
      placeholders.push(`($1, ${i}, 'AVAILABLE')`);
    }
    await client.query(
      `INSERT INTO seats (event_id, seat_no, status) VALUES ${placeholders.join(',')}`,
      [eventId],
    );
    await client.query('COMMIT');

    // Prime Redis inventory counter
    await redis.set(`available_seats:${eventId}`, TOTAL_SEATS);
    await redis.del(`queue:${eventId}`);

    logger.info({ eventId, totalSeats: TOTAL_SEATS }, 'seeded event');
    console.log(`SEED_EVENT_ID=${eventId}`);
    return eventId;
  } catch (err) {
    await client.query('ROLLBACK');
    throw err;
  } finally {
    client.release();
  }
}

if (require.main === module) {
  seed()
    .then(() => Promise.all([pool.end(), redis.quit()]))
    .catch((err) => {
      logger.error({ err }, 'seed failed');
      process.exit(1);
    });
}

module.exports = seed;
