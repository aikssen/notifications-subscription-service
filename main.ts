import express from 'express';
import { Kafka } from 'kafkajs';
import { Pool } from 'pg';
import { randomUUID } from 'crypto';
import dotenv from 'dotenv';
dotenv.config();

console.log('========= MOCK SERVER STARTED =============');

const app = express();
app.use(express.json());
const PORT = Number(process.env.SUBSCRIPTIONS_PORT ?? 3001);

const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
});

const kafka = new Kafka({
  clientId: process.env.KAFKA_CLIENT_ID ?? 'subscriptions-mock',
  brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',')
});

const producer = kafka.producer();

async function initKafka() {
  await producer.connect();
  console.log('🚀 Kafka producer connected');
}

app.post('/subscriptions', async (req, res) => {
  const {
    client_id,
    webhook_url,
    method,
    code_expected,
    events,
  } = req.body;

  if (!client_id || !webhook_url || !method || !code_expected || !events) {
    return res.status(400).json({
      error: 'missing_required_fields',
    });
  }

  const id = randomUUID();
  const now = new Date();

  try {
    await pool.query(
      `
      INSERT INTO subscriptions (
        id,
        client_id,
        webhook_url,
        http_method,
        expected_status,
        event_type,
        status,
        created_at,
        updated_at
      ) VALUES (
        $1, $2, $3, $4, $5, $6, 'active', $7, $7
      )
      `,
      [
        id,
        client_id,
        webhook_url,
        method,
        code_expected,
        events,
        now,
      ]
    );

    console.log('📌 Subscription created', {
      id,
      client_id,
      event_type: events,
    });

    return res.status(201).json({
      subscription_id: id,
      client_id,
      status: 'active',
      webhook_url,
      http_method: method,
      expected_status: code_expected,
      event_type: events,
      created_at: now.toISOString(),
      updated_at: now.toISOString(),
    });
  } catch (err) {
    console.error('❌ Failed to create subscription', err);
    return res.status(500).json({
      error: 'subscription_creation_failed',
    });
  }
});

// app.get('/subscriptions/resolve', (_req, res) => {
//   console.log('📥 /subscriptions/resolve');
//   console.log('➡️ URL:', _req.originalUrl);
//   console.log('➡️ Headers:', _req.headers);
//   console.log('----------------------------------');
  // res.json({
  //   subscription_id: 'e3f4b29c-3a3b-44c1-8f19',
  //   client_id: 'b592d358-adf0-4782-b90e-d8ee4118ddcd',
  //   status: 'active',
  //   webhook_url: 'http://localhost:3001/subscriptions/webhook',
  //   http_method: 'POST',
  //   expected_status: 201,
  //   event_type: 'credit_card_payment',
  //   created_at: '2026-05-18T16:00:00Z',
  //   updated_at: '2026-05-18T16:00:00Z'
  // });
// });

app.get('/subscriptions/resolve', async (req, res) => {
  const { client_id, event_type } = req.query;

  console.log('📥 /subscriptions/resolve');
  console.log('➡️ Query:', req.query);

  if (!client_id || !event_type) {
    return res.status(400).json({
      error: 'missing_query_params',
      required: ['client_id', 'event_type'],
    });
  }

  try {
    const result = await pool.query(
      `
      SELECT
        id              AS subscription_id,
        client_id,
        status,
        webhook_url,
        http_method,
        expected_status,
        event_type,
        created_at,
        updated_at
      FROM subscriptions
      WHERE client_id = $1
        AND event_type = $2
        AND status = 'active'
      ORDER BY created_at DESC
      LIMIT 1
      `,
      [client_id, event_type]
    );

    if (result.rowCount === 0) {
      console.log('⚠️ No subscription found');
      return res.status(404).json({
        error: 'subscription_not_found',
      });
    }

    console.log('✅ Subscription resolved', result.rows[0]);

    return res.status(200).json(result.rows[0]);
  } catch (err) {
    console.error('❌ Failed to resolve subscription', err);
    return res.status(500).json({
      error: 'subscription_resolve_failed',
    });
  }
});

app.post('/subscriptions/webhook', (req, res) => {
  console.log('🔔 WEBHOOK RECEIVED');
  console.log('➡️ URL:', req.originalUrl);
  console.log('➡️ Headers:', req.headers);
  console.log('➡️ Body:', req.body);

  // --- random behavior ---
  const shouldFail = Math.random() < 0.5; // 50% fail / 50% success

  if (shouldFail) {
    console.log('❌ WEBHOOK RESPONSE: 500 (simulated failure)');
    console.log('----------------------------------');

    return res.status(500).json({
      error: 'internal_error',
      message: 'Simulated webhook failure'
    });
  }

  console.log('✅ WEBHOOK RESPONSE: 200 (simulated success)');
  console.log('----------------------------------');

  return res.status(200).json({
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