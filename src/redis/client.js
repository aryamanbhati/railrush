const Redis = require('ioredis');
const { redis } = require('../config');

const client = new Redis(redis.url, {
  maxRetriesPerRequest: 5,
  enableReadyCheck: true,
  lazyConnect: false,
});

client.on('error', (err) => {
  // Avoid unhandled error events; logging handled by caller
  if (process.env.NODE_ENV !== 'test') {
    // eslint-disable-next-line no-console
    console.error('[redis]', err.message);
  }
});

module.exports = client;
