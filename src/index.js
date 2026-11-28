const express = require('express');
const pinoHttp = require('pino-http');
const logger = require('./logger');
const config = require('./config');
const health = require('./routes/health');
const booking = require('./routes/booking');
const producer = require('./kafka/producer');
const scripts = require('./redis/scripts');

async function startApi() {
  await producer.connect();
  await scripts.loadScripts();
  const app = express();
  app.use(express.json());
  app.use(pinoHttp({ logger }));
  app.use(health);
  app.use(booking);
  app.use((err, _req, res, _next) => {
    logger.error({ err }, 'unhandled');
    res.status(500).json({ error: 'internal_error', message: err.message });
  });
  await new Promise((resolve) => app.listen(config.port, resolve));
  logger.info({ port: config.port }, 'api listening');
}

async function startWorker() {
  await producer.connect();
  await scripts.loadScripts();
  const consumer = require('./kafka/consumer');
  await consumer.start();
}

async function startWs() {
  await scripts.loadScripts();
  const ws = require('./ws/server');
  await ws.start(config.port);
}

async function startSweeper() {
  await producer.connect();
  await scripts.loadScripts();
  const sweeper = require('./services/expirySweeper');
  await sweeper.start();
}

async function main() {
  const modes = {
    api: startApi,
    worker: startWorker,
    ws: startWs,
    sweeper: startSweeper,
  };
  const run = modes[config.service];
  if (!run) {
    logger.error({ service: config.service }, 'unknown SERVICE');
    process.exit(2);
  }
  await run();
}

if (require.main === module) {
  main().catch((err) => {
    logger.error({ err }, 'boot failed');
    process.exit(1);
  });
}

module.exports = { startApi, startWorker, startWs, startSweeper };
