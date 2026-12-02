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

const SERVICE_NAME = 'deal-service';
const STAGES = {
  discovery: 20,
  proposal: 50,
  negotiation: 75,
  closed_won: 100,
  closed_lost: 0
};
const VALID_STAGES = Object.keys(STAGES);

const SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS deals (
  id UUID PRIMARY KEY,
  title VARCHAR(255) NOT NULL,
  customer_id VARCHAR(100) DEFAULT '',
  customer_name VARCHAR(255) DEFAULT '',
  value NUMERIC(14, 2) NOT NULL DEFAULT 0,
  currency VARCHAR(10) NOT NULL DEFAULT 'USD',
  stage VARCHAR(50) NOT NULL DEFAULT 'discovery',
  probability INTEGER NOT NULL DEFAULT 20,
  owner_id VARCHAR(100) DEFAULT '',
  expected_close_date DATE DEFAULT NULL,
  source_lead_id VARCHAR(100) DEFAULT NULL,
  closed_at TIMESTAMPTZ DEFAULT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
`;

function mapRow(r) {
  return {
    id: r.id,
    title: r.title,
    customerId: r.customer_id ?? r.customerId ?? '',
    customerName: r.customer_name ?? r.customerName ?? '',
    value: Number(r.value ?? 0),
    currency: r.currency || 'USD',
    stage: r.stage,
    probability: Number(r.probability ?? STAGES[r.stage] ?? 0),
    weightedValue: Math.round(Number(r.value ?? 0) * (Number(r.probability ?? 0) / 100) * 100) / 100,
    ownerId: r.owner_id ?? r.ownerId ?? '',
    expectedCloseDate: r.expected_close_date ?? r.expectedCloseDate ?? null,
    sourceLeadId: r.source_lead_id ?? r.sourceLeadId ?? null,
    closedAt: r.closed_at ?? r.closedAt ?? null,
    createdAt: r.created_at ?? r.createdAt,
    updatedAt: r.updated_at ?? r.updatedAt
  };
}

export async function createDealService(config = {}) {
  const logger = createLogger(SERVICE_NAME);
  const metrics = createMetrics(SERVICE_NAME);
  const db = createDatabase({ connectionString: config.databaseUrl, logger });
  const eventBus = new KafkaEventBus({ serviceName: SERVICE_NAME, logger, metrics });

  const dealsCountGauge = new metrics.client.Gauge({
    name: 'crm_deals_total',
    help: 'Current number of deals by pipeline stage',
    labelNames: ['stage'],
    registers: [metrics.register]
  });

  const pipelineValueGauge = new metrics.client.Gauge({
    name: 'crm_deal_pipeline_value_usd',
    help: 'Total deal value in USD by stage',
    labelNames: ['stage'],
    registers: [metrics.register]
  });

  const dealsWonCounter = new metrics.client.Counter({
    name: 'crm_deals_won_total',
    help: 'Cumulative count of won deals',
    registers: [metrics.register]
  });

  const dealsWonRevenueCounter = new metrics.client.Counter({
    name: 'crm_deals_won_revenue_usd_total',
    help: 'Cumulative revenue from closed-won deals in USD',
    registers: [metrics.register]
  });

  await db.init(SCHEMA_SQL);
  await eventBus.connectProducer();

  const memDeals = new Map();

  async function refreshPipelineMetrics() {
    const counts = Object.fromEntries(VALID_STAGES.map((s) => [s, 0]));
    const values = Object.fromEntries(VALID_STAGES.map((s) => [s, 0]));

    if (db.mode === 'memory') {
      for (const d of memDeals.values()) {
        counts[d.stage] = (counts[d.stage] || 0) + 1;
        values[d.stage] = (values[d.stage] || 0) + Number(d.value);
      }
    } else {
      const { rows } = await db.query(
        'SELECT stage, COUNT(*)::int AS total, COALESCE(SUM(value), 0)::float AS total_value FROM deals GROUP BY stage'
      );
      for (const r of rows) {
        counts[r.stage] = r.total;
        values[r.stage] = Number(r.total_value);
      }
    }

    for (const stage of VALID_STAGES) {
      dealsCountGauge.set({ stage }, counts[stage]);
      pipelineValueGauge.set({ stage }, values[stage]);
    }
  }

  async function createDealRecord(input) {
    const now = new Date().toISOString();
    const stage = VALID_STAGES.includes(input.stage) ? input.stage : 'discovery';
    const probability = input.probability !== undefined ? Number(input.probability) : STAGES[stage];
    const record = {
      id: crypto.randomUUID(),
      title: input.title.trim(),
      customer_id: input.customerId || '',
      customer_name: input.customerName || '',
      value: Number(input.value || 0),
      currency: input.currency || 'USD',
      stage,
      probability,
      owner_id: input.ownerId || '',
      expected_close_date: input.expectedCloseDate || null,
      source_lead_id: input.sourceLeadId || null,
      closed_at: stage === 'closed_won' || stage === 'closed_lost' ? now : null,
      created_at: now,
      updated_at: now
    };

    let deal;
    if (db.mode === 'memory') {
      memDeals.set(record.id, record);
      deal = mapRow(record);
    } else {
      const { rows } = await db.query(
        `INSERT INTO deals (id, title, customer_id, customer_name, value, currency, stage, probability, owner_id, expected_close_date, source_lead_id, closed_at, created_at, updated_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14) RETURNING *`,
        [
          record.id,
          record.title,
          record.customer_id,
          record.customer_name,
          record.value,
          record.currency,
          record.stage,
          record.probability,
          record.owner_id,
          record.expected_close_date,
          record.source_lead_id,
          record.closed_at,
          record.created_at,
          record.updated_at
        ]
      );
      deal = mapRow(rows[0]);
    }

    await refreshPipelineMetrics();
    return deal;
  }

  // Subscribe to Kafka: auto-open discovery deal when a lead converts with createDeal=true
  await eventBus.subscribe({
    groupId: 'deal-service-group',
    topics: [CRM_TOPICS.LEAD, CRM_TOPICS.CUSTOMER],
    onEvent: async (_topic, envelope) => {
      if (envelope.eventType === 'lead.converted' && envelope.payload?.createDeal) {
        const p = envelope.payload;
        const deal = await createDealRecord({
          title: p.dealTitle || `${p.company || p.name} Deal`,
          customerName: p.name,
          value: Number(p.dealValue || 10000),
          stage: 'discovery',
          ownerId: p.assignedTo || '',
          sourceLeadId: p.leadId
        });
        logger.info('Auto-created deal from converted lead', { dealId: deal.id, leadId: p.leadId });
        await eventBus.publish(CRM_TOPICS.DEAL, 'deal.created', deal, {
          key: deal.id,
          correlationId: envelope.correlationId
        });
      } else if (envelope.eventType === 'customer.created' && envelope.payload?.sourceLeadId) {
        const { id: customerId, name: customerName, sourceLeadId } = envelope.payload;
        if (db.mode === 'memory') {
          for (const d of memDeals.values()) {
            if (d.source_lead_id === sourceLeadId && !d.customer_id) {
              d.customer_id = customerId;
              d.customer_name = customerName;
            }
          }
        } else {
          await db.query(
            `UPDATE deals SET customer_id = $1, customer_name = $2 WHERE source_lead_id = $3 AND (customer_id = '' OR customer_id IS NULL)`,
            [customerId, customerName, sourceLeadId]
          );
        }
      }
    }
  });

  await refreshPipelineMetrics();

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

  app.get('/api/deals/summary', requireAuth, async (_req, res, next) => {
    try {
      let deals;
      if (db.mode === 'memory') deals = [...memDeals.values()].map(mapRow);
      else {
        const { rows } = await db.query('SELECT * FROM deals');
        deals = rows.map(mapRow);
      }

      const byStage = {};
      let totalOpenValue = 0;
      let weightedForecast = 0;
      let wonRevenue = 0;

      for (const stage of VALID_STAGES) {
        byStage[stage] = { count: 0, totalValue: 0, weightedValue: 0 };
      }

      for (const d of deals) {
        byStage[d.stage].count += 1;
        byStage[d.stage].totalValue += d.value;
        byStage[d.stage].weightedValue += d.weightedValue;
        if (d.stage === 'closed_won') wonRevenue += d.value;
        else if (d.stage !== 'closed_lost') {
          totalOpenValue += d.value;
          weightedForecast += d.weightedValue;
        }
      }

      res.json({
        totalDeals: deals.length,
        totalOpenValue,
        weightedForecast: Math.round(weightedForecast * 100) / 100,
        wonRevenue,
        byStage
      });
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/deals', requireAuth, async (req, res, next) => {
    try {
      const { stage, customerId } = req.query;
      let items;
      if (db.mode === 'memory') {
        items = [...memDeals.values()].map(mapRow);
        if (stage) items = items.filter((d) => d.stage === stage);
        if (customerId) items = items.filter((d) => d.customerId === customerId);
        items.sort((a, b) => b.createdAt.localeCompare(a.createdAt));
      } else {
        const clauses = [];
        const params = [];
        if (stage) {
          params.push(stage);
          clauses.push(`stage = $${params.length}`);
        }
        if (customerId) {
          params.push(customerId);
          clauses.push(`customer_id = $${params.length}`);
        }
        const where = clauses.length ? `WHERE ${clauses.join(' AND ')}` : '';
        const { rows } = await db.query(`SELECT * FROM deals ${where} ORDER BY created_at DESC`, params);
        items = rows.map(mapRow);
      }
      res.json({ data: items, total: items.length });
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/deals/:id', requireAuth, async (req, res, next) => {
    try {
      let row;
      if (db.mode === 'memory') row = memDeals.get(req.params.id);
      else {
        const { rows } = await db.query('SELECT * FROM deals WHERE id = $1', [req.params.id]);
        row = rows[0];
      }
      if (!row) return res.status(404).json({ error: 'Deal not found' });
      res.json({ data: mapRow(row) });
    } catch (err) {
      next(err);
    }
  });

  app.post('/api/deals', requireAuth, async (req, res, next) => {
    try {
      const { title, value } = req.body || {};
      if (!title || value === undefined) {
        return res.status(400).json({ error: 'title and value are required' });
      }
      const deal = await createDealRecord({
        ...req.body,
        ownerId: req.body.ownerId || req.user.sub
      });

      await eventBus.publish(CRM_TOPICS.DEAL, 'deal.created', deal, {
        key: deal.id,
        correlationId: req.correlationId
      });

      if (deal.stage === 'closed_won') {
        dealsWonCounter.inc();
        dealsWonRevenueCounter.inc(deal.value);
        await eventBus.publish(CRM_TOPICS.DEAL, 'deal.won', deal, {
          key: deal.id,
          correlationId: req.correlationId
        });
      }

      res.status(201).json({ data: deal });
    } catch (err) {
      next(err);
    }
  });

  app.patch('/api/deals/:id/stage', requireAuth, async (req, res, next) => {
    try {
      const { stage } = req.body || {};
      if (!VALID_STAGES.includes(stage)) {
        return res.status(400).json({ error: `stage must be one of: ${VALID_STAGES.join(', ')}` });
      }

      let existing;
      if (db.mode === 'memory') existing = memDeals.get(req.params.id);
      else {
        const { rows } = await db.query('SELECT * FROM deals WHERE id = $1', [req.params.id]);
        existing = rows[0];
      }
      if (!existing) return res.status(404).json({ error: 'Deal not found' });

      const prevStage = existing.stage;
      const now = new Date().toISOString();
      const probability = req.body.probability !== undefined ? Number(req.body.probability) : STAGES[stage];
      const closedAt = stage === 'closed_won' || stage === 'closed_lost' ? now : null;

      let updated;
      if (db.mode === 'memory') {
        existing.stage = stage;
        existing.probability = probability;
        existing.closed_at = closedAt;
        existing.updated_at = now;
        updated = mapRow(existing);
      } else {
        const { rows } = await db.query(
          `UPDATE deals SET stage=$1, probability=$2, closed_at=$3, updated_at=$4 WHERE id=$5 RETURNING *`,
          [stage, probability, closedAt, now, req.params.id]
        );
        updated = mapRow(rows[0]);
      }

      await refreshPipelineMetrics();

      await eventBus.publish(
        CRM_TOPICS.DEAL,
        'deal.stage_changed',
        { dealId: updated.id, title: updated.title, previousStage: prevStage, newStage: stage, value: updated.value },
        { key: updated.id, correlationId: req.correlationId }
      );

      if (prevStage !== 'closed_won' && stage === 'closed_won') {
        dealsWonCounter.inc();
        dealsWonRevenueCounter.inc(updated.value);
        await eventBus.publish(CRM_TOPICS.DEAL, 'deal.won', updated, {
          key: updated.id,
          correlationId: req.correlationId
        });
      } else if (prevStage !== 'closed_lost' && stage === 'closed_lost') {
        await eventBus.publish(CRM_TOPICS.DEAL, 'deal.lost', updated, {
          key: updated.id,
          correlationId: req.correlationId
        });
      }

      res.json({ data: updated });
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
