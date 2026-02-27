const express = require('express');
const { Kafka } = require('kafkajs');
const path = require('path');

const app = express();
app.use(express.json());

const KAFKA_BROKERS = (process.env.KAFKA_BROKERS || 'kafka-0.kafka:9092,kafka-1.kafka:9092,kafka-2.kafka:9092').split(',');
const KAFKA_TOPIC = process.env.KAFKA_TOPIC || 'test';

const kafka = new Kafka({
  clientId: 'kafka-test-app',
  brokers: KAFKA_BROKERS,
  retry: { retries: 5 }
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'kafka-test-group' });

let messages = [];
let connected = { producer: false, consumer: false };
let brokerInfo = null;

// Connect producer
async function connectProducer() {
  try {
    await producer.connect();
    connected.producer = true;
    console.log('Producer connected');
  } catch (err) {
    console.error('Producer connection error:', err.message);
  }
}

// Connect consumer
async function connectConsumer() {
  try {
    await consumer.connect();
    await consumer.subscribe({ topic: KAFKA_TOPIC, fromBeginning: true });
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const msg = {
          topic,
          partition,
          offset: message.offset,
          key: message.key ? message.key.toString() : null,
          value: message.value.toString(),
          timestamp: message.timestamp,
          receivedAt: new Date().toISOString()
        };
        messages.push(msg);
        if (messages.length > 100) messages = messages.slice(-100);
        console.log(`Consumed: ${msg.value} [partition=${partition}, offset=${message.offset}]`);
      }
    });
    connected.consumer = true;
    console.log('Consumer connected');
  } catch (err) {
    console.error('Consumer connection error:', err.message);
  }
}

// Get cluster info
async function getClusterInfo() {
  try {
    const admin = kafka.admin();
    await admin.connect();
    const cluster = await admin.describeCluster();
    const topics = await admin.listTopics();
    const topicMetadata = await admin.fetchTopicMetadata({ topics: [KAFKA_TOPIC] });
    await admin.disconnect();
    return { cluster, topics, topicMetadata: topicMetadata.topics };
  } catch (err) {
    return { error: err.message };
  }
}

// API: Health check
app.get('/api/health', async (req, res) => {
  const clusterInfo = await getClusterInfo();
  res.json({
    status: 'ok',
    kafka: {
      brokers: KAFKA_BROKERS,
      topic: KAFKA_TOPIC,
      producer: connected.producer ? 'connected' : 'disconnected',
      consumer: connected.consumer ? 'connected' : 'disconnected'
    },
    cluster: clusterInfo
  });
});

// API: Produce message
app.post('/api/produce', async (req, res) => {
  try {
    const { message, key } = req.body;
    if (!message) return res.status(400).json({ error: 'Message is required' });

    const result = await producer.send({
      topic: KAFKA_TOPIC,
      messages: [{ key: key || null, value: message }]
    });
    res.json({ success: true, result });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// API: Produce batch messages
app.post('/api/produce-batch', async (req, res) => {
  try {
    const { count, prefix } = req.body;
    const batchSize = Math.min(count || 10, 100);
    const msgPrefix = prefix || 'batch-msg';

    const kafkaMessages = Array.from({ length: batchSize }, (_, i) => ({
      key: `key-${i}`,
      value: `${msgPrefix}-${i}-${Date.now()}`
    }));

    const result = await producer.send({
      topic: KAFKA_TOPIC,
      messages: kafkaMessages
    });
    res.json({ success: true, count: batchSize, result });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// API: Get consumed messages
app.get('/api/messages', (req, res) => {
  res.json({ messages: messages.slice().reverse(), total: messages.length });
});

// API: Clear messages
app.delete('/api/messages', (req, res) => {
  messages = [];
  res.json({ success: true });
});

// Serve React frontend
app.use(express.static(path.join(__dirname, 'public')));
app.get('*', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

const PORT = process.env.PORT || 3000;

async function start() {
  await connectProducer();
  await connectConsumer();
  app.listen(PORT, () => {
    console.log(`Kafka Test App running on port ${PORT}`);
    console.log(`Brokers: ${KAFKA_BROKERS.join(', ')}`);
    console.log(`Topic: ${KAFKA_TOPIC}`);
  });
}

start().catch(console.error);
