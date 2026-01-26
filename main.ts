import express from 'express';
import { Kafka } from 'kafkajs';

console.log('🔥 main.ts started');

const app = express();
app.use(express.json());
const PORT = Number(process.env.SUBSCRIPTIONS_PORT ?? 3001);

const kafka = new Kafka({
  clientId: process.env.KAFKA_CLIENT_ID ?? 'subscriptions-mock',
  brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',')
});

const producer = kafka.producer();

async function initKafka() {
  await producer.connect();
  console.log('🚀 Kafka producer connected');
}

app.get('/subscriptions/resolve', (_req, res) => {
  console.log('📥 /subscriptions/resolve');
  console.log('➡️ URL:', _req.originalUrl);
  console.log('➡️ Headers:', _req.headers);
  console.log('----------------------------------');
  res.json({
    subscription_id: 'e3f4b29c-3a3b-44c1-8f19',
    client_id: 'b592d358-adf0-4782-b90e-d8ee4118ddcd',
    status: 'active',
    webhook_url: 'http://localhost:3001/subscriptions/webhook',
    http_method: 'POST',
    expected_status: 201,
    event_type: 'credit_card_payment',
    created_at: '2026-05-18T16:00:00Z',
    updated_at: '2026-05-18T16:00:00Z'
  });
});

app.post('/subscriptions/webhook', (req, res) => {
  console.log('🔔 WEBHOOK RECEIVED');
  console.log('➡️ URL:', req.originalUrl);
  console.log('➡️ Headers:', req.headers);
  console.log('➡️ Body:', req.body);
  console.log('----------------------------------');

  res.status(200).json({
    status: 'received'
  });
});

app.post('/subscriptions/kafka', async (req, res) => {
  const payload = req.body;

  console.log('📤 /subscriptions/kafka');
  console.log('➡️ Payload:', payload);

  try {
    await producer.send({
      topic: process.env.KAFKA_TOPIC ?? 'notifications.dispatch',
      messages: [
        {
          value: JSON.stringify(payload)
        }
      ]
    });

    console.log('✅ Message sent to Kafka');

    res.status(200).json({ status: 'sent' });
  } catch (error) {
    console.error('❌ Kafka publish failed', error);
    res.status(500).json({ error: 'kafka_publish_failed' });
  }
});


async function startServer() {
  try {
    await initKafka();
    
    app.listen(PORT, '0.0.0.0', () => { // Escuchar en todas las interfaces
      console.log(`🚀 Subscriptions mock server running on port ${PORT}`);
    });
  } catch (err) {
    console.error('Failed to start:', err);
    process.exit(1);
  }
}

startServer();