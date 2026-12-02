import crypto from 'node:crypto';
import express from 'express';
import cors from 'cors';
import {
  createLogger,
  createMetrics,
  createDatabase,
  KafkaEventBus,
  CRM_TOPICS,
  requireAuth,
  correlationMiddleware,
  errorHandler
} from '@pulsecrm/shared';

const SERVICE_NAME = 'notification-analytics-service';

const SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS notifications (
  id UUID PRIMARY KEY,
  channel VARCHAR(40) NOT NULL DEFAULT 'in_app',
  severity VARCHAR(20) NOT NULL DEFAULT 'info',
  title VARCHAR(255) NOT NULL,
  message TEXT NOT NULL,
  recipient_id VARCHAR(100) DEFAULT 'all',
  event_type VARCHAR(100) NOT NULL,
  metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
  read BOOLEAN NOT NULL DEFAULT FALSE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS crm_event_audit (
  id UUID PRIMARY KEY,
  topic VARCHAR(100) NOT NULL,
  event_type VARCHAR(100) NOT NULL,
  source_service VARCHAR(100) NOT NULL,
  correlation_id VARCHAR(100) DEFAULT '',
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
`;

function mapNotification(r) {
  return {
    id: r.id,
    channel: r.channel,
    severity: r.severity,
    title: r.title,
    message: r.message,
    recipientId: r.recipient_id ?? r.recipientId ?? 'all',
    eventType: r.event_type ?? r.eventType,
    metadata: r.metadata || {},
    read: Boolean(r.read),
    createdAt: r.created_at ?? r.createdAt
  };
}

export async function createNotificationAnalyticsService(config = {}) {
  const logger = createLogger(SERVICE_NAME);
  const metrics = createMetrics(SERVICE_NAME);
  const db = createDatabase({ connectionString: config.databaseUrl, logger });
  const eventBus = new KafkaEventBus({ serviceName: SERVICE_NAME, logger, metrics });

  const notificationsDispatched = new metrics.client.Counter({
    name: 'crm_notifications_dispatched_total',
    help: 'Total notifications generated from CRM Kafka events',
    labelNames: ['channel', 'severity', 'event_type'],
    registers: [metrics.register]
  });

  const analyticsRevenueGauge = new metrics.client.Gauge({
    name: 'crm_analytics_revenue_won_usd',
    help: 'Total closed-won revenue observed by analytics engine in USD',
    registers: [metrics.register]
  });

  const analyticsConversionRateGauge = new metrics.client.Gauge({
    name: 'crm_analytics_lead_conversion_rate',
    help: 'Observed lead-to-customer conversion ratio (0 to 1)',
    registers: [metrics.register]
  });

  const analyticsFunnelGauge = new metrics.client.Gauge({
    name: 'crm_analytics_funnel_count',
    help: 'Observed CRM funnel counts from Kafka event stream',
    labelNames: ['entity'],
    registers: [metrics.register]
  });

  await db.init(SCHEMA_SQL);
  await eventBus.connectProducer();

  const memNotifications = [];
  const memAudit = [];

  const kpis = {
    usersRegistered: 0,
    customersCreated: 0,
    leadsCreated: 0,
    leadsConverted: 0,
    dealsCreated: 0,
    dealsWon: 0,
    dealsLost: 0,
    totalWonRevenueUsd: 0,
    eventsProcessed: 0
  };

  function updateAnalyticsMetrics() {
    analyticsRevenueGauge.set(kpis.totalWonRevenueUsd);
    const convRate = kpis.leadsCreated > 0 ? kpis.leadsConverted / kpis.leadsCreated : 0;
    analyticsConversionRateGauge.set(Number(convRate.toFixed(4)));
    analyticsFunnelGauge.set({ entity: 'leads_created' }, kpis.leadsCreated);
    analyticsFunnelGauge.set({ entity: 'leads_converted' }, kpis.leadsConverted);
    analyticsFunnelGauge.set({ entity: 'customers_created' }, kpis.customersCreated);
    analyticsFunnelGauge.set({ entity: 'deals_created' }, kpis.dealsCreated);
    analyticsFunnelGauge.set({ entity: 'deals_won' }, kpis.dealsWon);
    analyticsFunnelGauge.set({ entity: 'deals_lost' }, kpis.dealsLost);
  }

  async function saveNotification({ channel = 'in_app', severity = 'info', title, message, recipientId = 'all', eventType, metadata = {} }) {
    const rec = {
      id: crypto.randomUUID(),
      channel,
      severity,
      title,
      message,
      recipient_id: recipientId,
      event_type: eventType,
      metadata,
      read: false,
      created_at: new Date().toISOString()
    };

    if (db.mode === 'memory') {
      memNotifications.unshift(rec);
      if (memNotifications.length > 500) memNotifications.pop();
    } else {
      await db.query(
        `INSERT INTO notifications (id, channel, severity, title, message, recipient_id, event_type, metadata, read, created_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8::jsonb,$9,$10)`,
        [
          rec.id,
          rec.channel,
          rec.severity,
          rec.title,
          rec.message,
          rec.recipient_id,
          rec.event_type,
          JSON.stringify(rec.metadata),
          rec.read,
          rec.created_at
        ]
      );
    }

    notificationsDispatched.inc({ channel, severity, event_type: eventType });
    return mapNotification(rec);
  }

  async function recordAudit(topic, envelope) {
    const rec = {
      id: envelope.eventId || crypto.randomUUID(),
      topic,
      event_type: envelope.eventType || 'unknown',
      source_service: envelope.source || 'unknown',
      correlation_id: envelope.correlationId || '',
      payload: envelope.payload || {},
      occurred_at: envelope.timestamp || new Date().toISOString()
    };

    if (db.mode === 'memory') {
      memAudit.unshift(rec);
      if (memAudit.length > 1000) memAudit.pop();
    } else {
      await db.query(
        `INSERT INTO crm_event_audit (id, topic, event_type, source_service, correlation_id, payload, occurred_at)
         VALUES ($1,$2,$3,$4,$5,$6::jsonb,$7) ON CONFLICT (id) DO NOTHING`,
        [
          rec.id,
          rec.topic,
          rec.event_type,
          rec.source_service,
          rec.correlation_id,
          JSON.stringify(rec.payload),
          rec.occurred_at
        ]
      );
    }
  }

  async function handleEvent(topic, envelope) {
    const { eventType, payload = {} } = envelope;
    kpis.eventsProcessed += 1;
    await recordAudit(topic, envelope);

    switch (eventType) {
      case 'user.registered':
        kpis.usersRegistered += 1;
        await saveNotification({
          channel: 'email',
          severity: 'info',
          title: 'New CRM Team Member Joined',
          message: `${payload.fullName || payload.email} joined as ${payload.role}`,
          recipientId: payload.userId || 'all',
          eventType,
          metadata: payload
        });
        break;
      case 'customer.created':
        kpis.customersCreated += 1;
        await saveNotification({
          channel: 'in_app',
          severity: 'success',
          title: 'New Customer Account Created',
          message: `${payload.name} (${payload.company || 'Independent'}) added to CRM`,
          recipientId: payload.ownerId || 'all',
          eventType,
          metadata: payload
        });
        break;
      case 'customer.stage_changed':
        if (payload.newStage === 'churn_risk') {
          await saveNotification({
            channel: 'slack',
            severity: 'warning',
            title: 'Customer Churn Risk Alert',
            message: `${payload.name} moved to churn_risk from ${payload.previousStage}`,
            eventType,
            metadata: payload
          });
        }
        break;
      case 'lead.created':
        kpis.leadsCreated += 1;
        break;
      case 'lead.high_score':
        await saveNotification({
          channel: 'slack',
          severity: 'warning',
          title: 'High-Priority Lead Detected',
          message: `Lead ${payload.name} (${payload.company || 'N/A'}) scored ${payload.score}/100 (est. $${payload.estimatedBudget})`,
          eventType,
          metadata: payload
        });
        break;
      case 'lead.converted':
        kpis.leadsConverted += 1;
        await saveNotification({
          channel: 'in_app',
          severity: 'success',
          title: 'Lead Converted to Customer',
          message: `Lead ${payload.name} converted! Auto-provisioning customer and pipeline opportunity.`,
          recipientId: payload.assignedTo || 'all',
          eventType,
          metadata: payload
        });
        break;
      case 'deal.created':
        kpis.dealsCreated += 1;
        break;
      case 'deal.won':
        kpis.dealsWon += 1;
        kpis.totalWonRevenueUsd += Number(payload.value || 0);
        await saveNotification({
          channel: 'slack',
          severity: 'success',
          title: 'Deal Closed Won!',
          message: `"${payload.title}" closed won for $${Number(payload.value || 0).toLocaleString()}!`,
          recipientId: payload.ownerId || 'all',
          eventType,
          metadata: payload
        });
        break;
      case 'deal.lost':
        kpis.dealsLost += 1;
        await saveNotification({
          channel: 'in_app',
          severity: 'warning',
          title: 'Deal Closed Lost',
          message: `"${payload.title}" ($${Number(payload.value || 0).toLocaleString()}) marked closed lost`,
          recipientId: payload.ownerId || 'all',
          eventType,
          metadata: payload
        });
        break;
      default:
        break;
    }

    updateAnalyticsMetrics();
  }

  await eventBus.subscribe({
    groupId: 'notification-analytics-group',
    topics: [CRM_TOPICS.AUTH, CRM_TOPICS.CUSTOMER, CRM_TOPICS.LEAD, CRM_TOPICS.DEAL],
    onEvent: handleEvent
  });

  updateAnalyticsMetrics();

  const app = express();
  app.use(cors());
  app.use(express.json());
  app.use(correlationMiddleware);
  app.use(metrics.metricsMiddleware);

  app.get('/health', async (_req, res) => {
    const dbOk = await db.healthCheck();
    const kafkaOk = eventBus.isHealthy();
    res.status(dbOk ? 200 : 503).json({
      service: SERVICE_NAME,
      status: dbOk && kafkaOk ? 'healthy' : 'degraded',
      dependencies: { database: dbOk ? 'up' : 'down', kafka: kafkaOk ? 'up' : 'down' },
      timestamp: new Date().toISOString()
    });
  });

  app.get('/metrics', metrics.metricsHandler);

  app.get('/api/notifications', requireAuth, async (req, res, next) => {
    try {
      const limit = Math.min(100, Number(req.query.limit || 50));
      let items;
      if (db.mode === 'memory') {
        items = memNotifications.slice(0, limit).map(mapNotification);
      } else {
        const { rows } = await db.query(
          'SELECT * FROM notifications ORDER BY created_at DESC LIMIT $1',
          [limit]
        );
        items = rows.map(mapNotification);
      }
      res.json({ data: items, total: items.length });
    } catch (err) {
      next(err);
    }
  });

  app.patch('/api/notifications/:id/read', requireAuth, async (req, res, next) => {
    try {
      let updated;
      if (db.mode === 'memory') {
        const found = memNotifications.find((n) => n.id === req.params.id);
        if (!found) return res.status(404).json({ error: 'Notification not found' });
        found.read = true;
        updated = mapNotification(found);
      } else {
        const { rows } = await db.query(
          'UPDATE notifications SET read = TRUE WHERE id = $1 RETURNING *',
          [req.params.id]
        );
        if (!rows[0]) return res.status(404).json({ error: 'Notification not found' });
        updated = mapNotification(rows[0]);
      }
      res.json({ data: updated });
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/analytics/overview', requireAuth, async (_req, res) => {
    const conversionRate =
      kpis.leadsCreated > 0 ? Math.round((kpis.leadsConverted / kpis.leadsCreated) * 10000) / 100 : 0;
    const winRate =
      kpis.dealsWon + kpis.dealsLost > 0
        ? Math.round((kpis.dealsWon / (kpis.dealsWon + kpis.dealsLost)) * 10000) / 100
        : 0;

    res.json({
      kpis: {
        ...kpis,
        leadConversionRatePct: conversionRate,
        dealWinRatePct: winRate
      },
      generatedAt: new Date().toISOString()
    });
  });

  app.get('/api/analytics/events', requireAuth, async (req, res, next) => {
    try {
      const limit = Math.min(100, Number(req.query.limit || 50));
      let events;
      if (db.mode === 'memory') {
        events = memAudit.slice(0, limit);
      } else {
        const { rows } = await db.query(
          'SELECT * FROM crm_event_audit ORDER BY occurred_at DESC LIMIT $1',
          [limit]
        );
        events = rows;
      }
      res.json({ data: events, total: events.length });
    } catch (err) {
      next(err);
    }
  });

  app.use(errorHandler(logger));

  return {
    app,
    logger,
    async close() {
      await eventBus.disconnect();
      await db.close();
    }
  };
}
