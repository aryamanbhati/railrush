const service = process.env.SERVICE || 'api';

module.exports = {
  service,
  port: parseInt(process.env.PORT || (service === 'ws' ? '3001' : '3000'), 10),
  kafka: {
    clientId: `railrush-${service}`,
    brokers: (process.env.KAFKA_BROKERS || 'localhost:29092').split(','),
    consumerGroup: process.env.KAFKA_GROUP || 'railrush-workers',
  },
  redis: {
    url: process.env.REDIS_URL || 'redis://localhost:6379',
  },
  postgres: {
    connectionString:
      process.env.DATABASE_URL ||
      'postgres://railrush:railrush@localhost:5432/railrush',
  },
  holdTtlSeconds: parseInt(process.env.HOLD_TTL_SECONDS || '300', 10),
  logLevel: process.env.LOG_LEVEL || 'info',
};
