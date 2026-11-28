const { Kafka, logLevel: klog } = require('kafkajs');
const { kafka } = require('../config');

const client = new Kafka({
  clientId: kafka.clientId,
  brokers: kafka.brokers,
  logLevel: klog.NOTHING,
  retry: { retries: 8 },
});

const producer = client.producer({ allowAutoTopicCreation: true });
let connected = false;

async function connect() {
  if (!connected) {
    await producer.connect();
    connected = true;
  }
  return producer;
}

async function publish(topic, key, value) {
  await connect();
  await producer.send({
    topic,
    messages: [{ key: String(key), value: JSON.stringify(value) }],
  });
}

async function disconnect() {
  if (connected) {
    await producer.disconnect();
    connected = false;
  }
}

module.exports = { producer, publish, connect, disconnect, client };
