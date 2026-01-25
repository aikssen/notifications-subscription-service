import express from 'express';

console.log('🔥 main.ts started');

const app = express();
app.use(express.json());

const PORT = Number(process.env.SUBSCRIPTIONS_PORT ?? 3001);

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

app.listen(PORT, () => {
  console.log(`🚀 Subscriptions mock server running on port ${PORT}`);
});