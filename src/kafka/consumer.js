const { Kafka, logLevel: klog } = require('kafkajs');
const { kafka } = require('../config');
const topics = require('./topics');
const logger = require('../logger');
const bookingService = require('../services/bookingService');

const client = new Kafka({
  clientId: `${kafka.clientId}-worker`,
  brokers: kafka.brokers,
  logLevel: klog.NOTHING,
});

const consumer = client.consumer({ groupId: kafka.consumerGroup });

async function start() {
  await consumer.connect();
  await consumer.subscribe({ topic: topics.BOOKING_REQUESTED, fromBeginning: false });

  await consumer.run({
    // Serialize per partition — per-eventId partitioning gives us fairness
    // (first request in, first processed). Redis Lua still guarantees
    // correctness even if this ordering were relaxed.
    partitionsConsumedConcurrently: 4,
    eachMessage: async ({ topic, partition, message }) => {
      let payload;
      try {
        payload = JSON.parse(message.value.toString());
      } catch (err) {
        logger.error({ err }, 'bad message payload');
        return;
      }
      try {
        await bookingService.handleBookingRequest(payload);
      } catch (err) {
        logger.error({ err, payload, topic, partition }, 'handler failed');
      }
    },
  });

  logger.info({ topic: topics.BOOKING_REQUESTED }, 'consumer running');
}

async function stop() {
  try {
    await consumer.disconnect();
  } catch (_) { /* ignore */ }
}

module.exports = { start, stop, consumer };
