/**
 * Local zero-infrastructure runner for all 6 PulseCRM microservices.
 * Runs all 6 services on ports 3000-3005 using in-memory storage & event bus
 * so you can develop and test the Web Console & APIs without Docker/Postgres/Kafka.
 */
process.env.STORAGE_MODE = process.env.STORAGE_MODE || 'memory';
process.env.KAFKA_MODE = process.env.KAFKA_MODE || 'memory';
process.env.LOG_LEVEL = process.env.LOG_LEVEL || 'info';

import { createAuthService } from '../services/auth-service/src/app.js';
import { createCustomerService } from '../services/customer-service/src/app.js';
import { createLeadService } from '../services/lead-service/src/app.js';
import { createDealService } from '../services/deal-service/src/app.js';
import { createNotificationAnalyticsService } from '../services/notification-analytics-service/src/app.js';
import { createApiGateway } from '../services/api-gateway/src/app.js';

const ports = {
  gateway: Number(process.env.GATEWAY_PORT || 3000),
  auth: Number(process.env.AUTH_PORT || 3001),
  customer: Number(process.env.CUSTOMER_PORT || 3002),
  lead: Number(process.env.LEAD_PORT || 3003),
  deal: Number(process.env.DEAL_PORT || 3004),
  analytics: Number(process.env.ANALYTICS_PORT || 3005)
};

const services = [];

function startHttp(name, app, port, close) {
  return new Promise((resolve) => {
    const server = app.listen(port, '127.0.0.1', () => {
      console.log(`[dev-local] ${name.padEnd(32)} -> http://127.0.0.1:${port}`);
      services.push({ name, server, close });
      resolve();
    });
  });
}

const auth = await createAuthService();
const customer = await createCustomerService();
const lead = await createLeadService();
const deal = await createDealService();
const analytics = await createNotificationAnalyticsService();

await startHttp('auth-service', auth.app, ports.auth, auth.close);
await startHttp('customer-service', customer.app, ports.customer, customer.close);
await startHttp('lead-service', lead.app, ports.lead, lead.close);
await startHttp('deal-service', deal.app, ports.deal, deal.close);
await startHttp('notification-analytics-service', analytics.app, ports.analytics, analytics.close);

const gateway = createApiGateway({
  authUrl: `http://127.0.0.1:${ports.auth}`,
  customerUrl: `http://127.0.0.1:${ports.customer}`,
  leadUrl: `http://127.0.0.1:${ports.lead}`,
  dealUrl: `http://127.0.0.1:${ports.deal}`,
  analyticsUrl: `http://127.0.0.1:${ports.analytics}`
});
await startHttp('api-gateway (Web Console)', gateway.app, ports.gateway, gateway.close);

console.log('\nPulseCRM local stack ready!');
console.log(`  Web Console : http://127.0.0.1:${ports.gateway}`);
console.log(`  Health Check: http://127.0.0.1:${ports.gateway}/health/all`);
console.log('  Admin Login : admin@pulsecrm.io / Admin123!\n');

async function shutdown(signal) {
  console.log(`\nReceived ${signal}, shutting down all 6 microservices...`);
  for (const s of services.reverse()) {
    await new Promise((r) => s.server.close(r));
    await s.close();
  }
  process.exit(0);
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
