import { describe, it, before, after } from 'node:test';
import assert from 'node:assert/strict';

process.env.STORAGE_MODE = 'memory';
process.env.KAFKA_MODE = 'memory';
process.env.LOG_LEVEL = 'error';
process.env.JWT_SECRET = 'test-jwt-secret';

import { createAuthService } from '../services/auth-service/src/app.js';
import { createCustomerService } from '../services/customer-service/src/app.js';
import { createLeadService } from '../services/lead-service/src/app.js';
import { createDealService } from '../services/deal-service/src/app.js';
import { createNotificationAnalyticsService } from '../services/notification-analytics-service/src/app.js';
import { createApiGateway } from '../services/api-gateway/src/app.js';

function listenEphemeral(app) {
  return new Promise((resolve) => {
    const server = app.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      resolve({ server, url: `http://127.0.0.1:${port}` });
    });
  });
}

async function waitFor(conditionFn, timeoutMs = 3000, intervalMs = 50) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    const res = await conditionFn();
    if (res) return res;
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error('Timed out waiting for async event propagation');
}

describe('PulseCRM 6-Microservice Platform E2E', () => {
  const handles = [];
  let gatewayUrl;
  let serviceUrls = {};
  let authToken;

  before(async () => {
    const authSvc = await createAuthService();
    const customerSvc = await createCustomerService();
    const leadSvc = await createLeadService();
    const dealSvc = await createDealService();
    const analyticsSvc = await createNotificationAnalyticsService();

    const authListen = await listenEphemeral(authSvc.app);
    const customerListen = await listenEphemeral(customerSvc.app);
    const leadListen = await listenEphemeral(leadSvc.app);
    const dealListen = await listenEphemeral(dealSvc.app);
    const analyticsListen = await listenEphemeral(analyticsSvc.app);

    const gatewaySvc = createApiGateway({
      authUrl: authListen.url,
      customerUrl: customerListen.url,
      leadUrl: leadListen.url,
      dealUrl: dealListen.url,
      analyticsUrl: analyticsListen.url
    });
    const gatewayListen = await listenEphemeral(gatewaySvc.app);

    gatewayUrl = gatewayListen.url;
    serviceUrls = {
      'api-gateway': gatewayListen.url,
      'auth-service': authListen.url,
      'customer-service': customerListen.url,
      'lead-service': leadListen.url,
      'deal-service': dealListen.url,
      'notification-analytics-service': analyticsListen.url
    };

    handles.push(
      { server: gatewayListen.server, close: gatewaySvc.close },
      { server: authListen.server, close: authSvc.close },
      { server: customerListen.server, close: customerSvc.close },
      { server: leadListen.server, close: leadSvc.close },
      { server: dealListen.server, close: dealSvc.close },
      { server: analyticsListen.server, close: analyticsSvc.close }
    );
  });

  after(async () => {
    for (const h of handles) {
      await new Promise((r) => h.server.close(r));
      await h.close();
    }
  });

  it('reports all 6 microservices healthy via API Gateway /health/all', async () => {
    const res = await fetch(`${gatewayUrl}/health/all`);
    assert.equal(res.status, 200);
    const body = await res.json();
    assert.equal(body.overall, 'healthy');
    assert.equal(Object.keys(body.services).length, 5);
    for (const svc of Object.values(body.services)) {
      assert.equal(svc.reachable, true);
      assert.equal(svc.status, 'healthy');
    }
  });

  it('authenticates seeded admin and registers a new sales rep via Kafka-emitting auth-service', async () => {
    const loginRes = await fetch(`${gatewayUrl}/api/auth/login`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ email: 'admin@pulsecrm.io', password: 'Admin123!' })
    });
    assert.equal(loginRes.status, 200);
    const loginData = await loginRes.json();
    assert.ok(loginData.token);
    authToken = loginData.token;

    const regRes = await fetch(`${gatewayUrl}/api/auth/register`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        email: 'rep@pulsecrm.io',
        password: 'Password123!',
        fullName: 'Sara Rep',
        role: 'sales_rep',
        team: 'Enterprise'
      })
    });
    assert.equal(regRes.status, 201);
    const regData = await regRes.json();
    assert.equal(regData.user.role, 'sales_rep');
  });

  it('executes full event-driven CRM flow: Lead -> Convert -> Auto Customer & Deal -> Closed Won -> LTV & Analytics', async () => {
    const headers = {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${authToken}`
    };

    // 1. Create a high-value lead
    const createLeadRes = await fetch(`${gatewayUrl}/api/leads`, {
      method: 'POST',
      headers,
      body: JSON.stringify({
        name: 'Alice Enterprise',
        email: 'alice@acme.io',
        phone: '+1-555-0199',
        company: 'Acme Corp',
        source: 'referral',
        estimatedBudget: 75000
      })
    });
    assert.equal(createLeadRes.status, 201);
    const { data: lead } = await createLeadRes.json();
    assert.ok(lead.score >= 80, `Expected high lead score >= 80, got ${lead.score}`);

    // 2. Convert lead -> emits lead.converted event
    const convertRes = await fetch(`${gatewayUrl}/api/leads/${lead.id}/convert`, {
      method: 'POST',
      headers,
      body: JSON.stringify({ createDeal: true, dealValue: 75000 })
    });
    assert.equal(convertRes.status, 200);

    // 3. Verify customer-service auto-created Customer from Kafka event
    const customer = await waitFor(async () => {
      const r = await fetch(`${gatewayUrl}/api/customers?search=alice@acme.io`, { headers });
      const b = await r.json();
      return b.data.find((c) => c.email === 'alice@acme.io');
    });
    assert.equal(customer.company, 'Acme Corp');
    assert.equal(customer.sourceLeadId, lead.id);

    // 4. Verify deal-service auto-created Deal and linked it to Customer
    const deal = await waitFor(async () => {
      const r = await fetch(`${gatewayUrl}/api/deals`, { headers });
      const b = await r.json();
      return b.data.find((d) => d.sourceLeadId === lead.id && d.customerId === customer.id);
    });
    assert.equal(deal.stage, 'discovery');
    assert.equal(deal.value, 75000);

    // 5. Move deal to closed_won -> emits deal.won -> upgrades Customer LTV & stage to VIP
    const winRes = await fetch(`${gatewayUrl}/api/deals/${deal.id}/stage`, {
      method: 'PATCH',
      headers,
      body: JSON.stringify({ stage: 'closed_won' })
    });
    assert.equal(winRes.status, 200);

    const updatedCustomer = await waitFor(async () => {
      const r = await fetch(`${gatewayUrl}/api/customers/${customer.id}`, { headers });
      const b = await r.json();
      return b.data.lifetimeValue === 75000 ? b.data : null;
    });
    assert.equal(updatedCustomer.stage, 'vip');

    // 6. Verify notification-analytics-service aggregated KPIs & generated notifications
    const overview = await waitFor(async () => {
      const r = await fetch(`${gatewayUrl}/api/analytics/overview`, { headers });
      const b = await r.json();
      return b.kpis.dealsWon === 1 ? b : null;
    });
    assert.equal(overview.kpis.totalWonRevenueUsd, 75000);
    assert.equal(overview.kpis.leadsConverted, 1);
    assert.equal(overview.kpis.customersCreated, 1);

    const notifRes = await fetch(`${gatewayUrl}/api/notifications`, { headers });
    const notifData = await notifRes.json();
    assert.ok(notifData.total >= 4, `Expected >= 4 notifications, got ${notifData.total}`);
  });

  it('exposes Prometheus /metrics on all 6 microservices with custom HTTP, Kafka, and CRM metrics', async () => {
    for (const [name, url] of Object.entries(serviceUrls)) {
      const res = await fetch(`${url}/metrics`);
      assert.equal(res.status, 200, `Metrics endpoint failed for ${name}`);
      const text = await res.text();
      assert.match(text, /crm_http_requests_total/, `Missing HTTP counter in ${name}`);
      assert.match(text, /crm_http_request_duration_seconds/, `Missing latency histogram in ${name}`);
      assert.match(text, /crm_nodejs_process_resident_memory_bytes/, `Missing Node.js metrics in ${name}`);
    }

    const analyticsMetrics = await (await fetch(`${serviceUrls['notification-analytics-service']}/metrics`)).text();
    assert.match(analyticsMetrics, /crm_analytics_revenue_won_usd\{service="notification-analytics-service"\} 75000/);
    assert.match(analyticsMetrics, /crm_kafka_events_consumed_total/);
    assert.match(analyticsMetrics, /crm_notifications_dispatched_total/);
  });
});
