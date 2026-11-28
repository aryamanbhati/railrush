const Redis = require('ioredis');
const { redis: redisCfg } = require('../config');
const bookingService = require('./bookingService');
const logger = require('../logger');

// Subscribes to Redis keyspace expiry notifications for hold:{eventId}:{seatId}
// keys, then hands each expiry to bookingService.expireHold which releases
// the seat and promotes the next queued waiter.
async function start() {
  const sub = new Redis(redisCfg.url);
  const channel = '__keyevent@0__:expired';
  await sub.subscribe(channel);
  logger.info({ channel }, 'expiry sweeper subscribed');

  sub.on('message', async (_ch, key) => {
    // key = "hold:{eventId}:{seatId}"
    const parts = key.split(':');
    if (parts.length !== 3 || parts[0] !== 'hold') return;
    const eventId = parts[1];
    const seatId = parts[2];
    try {
      const { promoted } = await bookingService.expireHold(eventId, seatId);
      logger.info({ eventId, seatId, promoted }, 'hold expired');
    } catch (err) {
      logger.error({ err, eventId, seatId }, 'expireHold failed');
    }
  });

  return sub;
}

module.exports = { start };
