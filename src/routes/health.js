const express = require('express');
const pool = require('../db/pool');
const redis = require('../redis/client');

const router = express.Router();

router.get('/health', async (_req, res) => {
  const checks = { pg: 'unknown', redis: 'unknown' };
  try {
    await pool.query('SELECT 1');
    checks.pg = 'ok';
  } catch (err) {
    checks.pg = `err:${err.message}`;
  }
  try {
    const pong = await redis.ping();
    checks.redis = pong === 'PONG' ? 'ok' : 'weird';
  } catch (err) {
    checks.redis = `err:${err.message}`;
  }
  const ok = checks.pg === 'ok' && checks.redis === 'ok';
  res.status(ok ? 200 : 503).json({ status: ok ? 'ok' : 'degraded', checks });
});

module.exports = router;
