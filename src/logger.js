const pino = require('pino');
const { logLevel, service } = require('./config');

const logger = pino({
  level: logLevel,
  base: { service },
  timestamp: pino.stdTimeFunctions.isoTime,
});

module.exports = logger;
