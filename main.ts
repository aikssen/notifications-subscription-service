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

const UUID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

function isUuid(value: unknown): value is string {
  return typeof value === 'string' && UUID_PATTERN.test(value);
}

function isNonEmptyString(value: unknown): value is string {
  return typeof value === 'string' && value.trim() !== '';
}

function isHttpUrl(value: unknown): value is string {
  if (typeof value !== 'string') return false;

  try {
    const url = new URL(value);
    return url.protocol === 'http:' || url.protocol === 'https:';
  } catch {
    return false;
  }
}

function isDispatchEvent(value: unknown): boolean {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false;

  const event = value as Record<string, unknown>;
  return (
    isUuid(event.event_id) &&
    isUuid(event.client_id) &&
    isNonEmptyString(event.event_type) &&
    !!event.event_payload &&
    typeof event.event_payload === 'object' &&
    !Array.isArray(event.event_payload) &&
    ['SYSTEM', 'RETRY_SERVICE', 'SELF_SERVICE'].includes(
      String(event.dispatch_source)
    ) &&
    typeof event.timestamp === 'string' &&
    !Number.isNaN(Date.parse(event.timestamp))
  );
}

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
  console.log('Kafka producer connected');
}

app.post('/subscriptions', async (req, res) => {
  const {
    client_id,
    webhook_url,
    method,
    code_expected,
    events,
  } = req.body ?? {};

  if (
    !isUuid(client_id) ||
    !isHttpUrl(webhook_url) ||
    method !== 'POST' ||
    !Number.isInteger(code_expected) ||
    code_expected < 100 ||
    code_expected > 599 ||
    !isNonEmptyString(events)
  ) {
    return res.status(400).json({
      error: 'invalid_subscription',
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

    console.log('Subscription created', {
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
    console.error('Failed to create subscription', err);
    return res.status(500).json({
      error: 'subscription_creation_failed',
    });
  }
});

app.get('/subscriptions/resolve', async (req, res) => {
  const { client_id, event_type } = req.query;

  console.log('📥 /subscriptions/resolve');
  console.log('➡️ Query:', req.query);

  if (!isUuid(client_id) || !isNonEmptyString(event_type)) {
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

    console.log('Subscription resolved', result.rows[0]);

    return res.status(200).json(result.rows[0]);
  } catch (err) {
    console.error('Failed to resolve subscription', err);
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

  const responseStatus = Number(req.query.status ?? 200);

  if (responseStatus !== 200 && responseStatus !== 500) {
    return res.status(400).json({
      error: 'status_must_be_200_or_500',
    });
  }

  if (responseStatus === 500) {
    console.log('WEBHOOK RESPONSE: 500 (simulated failure)');
    console.log('----------------------------------');

    return res.status(500).json({
      error: 'internal_error',
      message: 'Simulated webhook failure'
    });
  }

  console.log('WEBHOOK RESPONSE: 200 (simulated success)');
  console.log('----------------------------------');

  return res.status(200).json({
    status: 'received'
  });
});

app.post('/subscriptions/kafka', async (req, res) => {
  const payload = req.body;

  console.log('/subscriptions/kafka');
  console.log('Payload:', payload);

  if (!isDispatchEvent(payload)) {
    return res.status(400).json({ error: 'invalid_dispatch_event' });
  }

  try {
    await producer.send({
      topic: process.env.KAFKA_TOPIC ?? 'notifications.dispatch',
      messages: [
        {
          value: JSON.stringify(payload)
        }
      ]
    });

    console.log('Message sent to Kafka');

    res.status(200).json({ status: 'sent' });
  } catch (error) {
    console.error('Kafka publish failed', error);
    res.status(500).json({ error: 'kafka_publish_failed' });
  }
});


async function startServer() {
  try {
    await initKafka();

    const server = app.listen(PORT, '0.0.0.0', () => { // Escuchar en todas las interfaces
      console.log(`Subscriptions mock server running on port ${PORT}`);
    });

    let shuttingDown = false;

    async function shutdown(signal: NodeJS.Signals): Promise<void> {
      if (shuttingDown) return;
      shuttingDown = true;

      console.log(`Received ${signal}, shutting down subscriptions mock`);

      let exitCode = 0;

      try {
        await new Promise<void>((resolve, reject) => {
          server.close(error => error ? reject(error) : resolve());
        });
      } catch (error) {
        exitCode = 1;
        console.error('Failed to close HTTP server', error);
      }

      try {
        await producer.disconnect();
      } catch (error) {
        exitCode = 1;
        console.error('Failed to disconnect Kafka producer', error);
      }

      try {
        await pool.end();
      } catch (error) {
        exitCode = 1;
        console.error('Failed to close PostgreSQL pool', error);
      }

      if (exitCode === 0) {
        console.log('Subscriptions mock stopped');
      }

      process.exitCode = exitCode;
    }

    for (const signal of ['SIGINT', 'SIGTERM'] as const) {
      process.once(signal, () => {
        void shutdown(signal);
      });
    }
  } catch (err) {
    console.error('Failed to start:', err);
    process.exit(1);
  }
}

startServer();
