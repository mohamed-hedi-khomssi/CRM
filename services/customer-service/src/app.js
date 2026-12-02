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

const SERVICE_NAME = 'customer-service';
const VALID_STAGES = ['prospect', 'active', 'vip', 'churn_risk', 'churned'];

const SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS customers (
  id UUID PRIMARY KEY,
  name VARCHAR(255) NOT NULL,
  email VARCHAR(255) UNIQUE NOT NULL,
  phone VARCHAR(50) DEFAULT '',
  company VARCHAR(255) DEFAULT '',
  industry VARCHAR(120) DEFAULT 'Technology',
  stage VARCHAR(50) NOT NULL DEFAULT 'prospect',
  lifetime_value NUMERIC(14, 2) NOT NULL DEFAULT 0,
  owner_id VARCHAR(100) DEFAULT '',
  source_lead_id VARCHAR(100) DEFAULT NULL,
  tags JSONB NOT NULL DEFAULT '[]'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
`;

function mapRow(r) {
  return {
    id: r.id,
    name: r.name,
    email: r.email,
    phone: r.phone || '',
    company: r.company || '',
    industry: r.industry || 'Technology',
    stage: r.stage,
    lifetimeValue: Number(r.lifetime_value ?? r.lifetimeValue ?? 0),
    ownerId: r.owner_id ?? r.ownerId ?? '',
    sourceLeadId: r.source_lead_id ?? r.sourceLeadId ?? null,
    tags: Array.isArray(r.tags) ? r.tags : [],
    createdAt: r.created_at ?? r.createdAt,
    updatedAt: r.updated_at ?? r.updatedAt
  };
}

export async function createCustomerService(config = {}) {
  const logger = createLogger(SERVICE_NAME);
  const metrics = createMetrics(SERVICE_NAME);
  const db = createDatabase({ connectionString: config.databaseUrl, logger });
  const eventBus = new KafkaEventBus({ serviceName: SERVICE_NAME, logger, metrics });

  const customersTotalGauge = new metrics.client.Gauge({
    name: 'crm_customers_total',
    help: 'Total customers managed by customer-service',
    labelNames: ['stage'],
    registers: [metrics.register]
  });

  await db.init(SCHEMA_SQL);
  await eventBus.connectProducer();

  const memCustomers = new Map();

  async function refreshStageMetrics() {
    const counts = Object.fromEntries(VALID_STAGES.map((s) => [s, 0]));
    if (db.mode === 'memory') {
      for (const c of memCustomers.values()) {
        counts[c.stage] = (counts[c.stage] || 0) + 1;
      }
    } else {
      const { rows } = await db.query('SELECT stage, COUNT(*)::int AS total FROM customers GROUP BY stage');
      for (const r of rows) counts[r.stage] = r.total;
    }
    for (const [stage, total] of Object.entries(counts)) {
      customersTotalGauge.set({ stage }, total);
    }
  }

  async function createCustomerRecord(input) {
    const now = new Date().toISOString();
    const record = {
      id: input.id || crypto.randomUUID(),
      name: input.name.trim(),
      email: input.email.trim().toLowerCase(),
      phone: input.phone || '',
      company: input.company || '',
      industry: input.industry || 'Technology',
      stage: VALID_STAGES.includes(input.stage) ? input.stage : 'prospect',
      lifetime_value: Number(input.lifetimeValue || 0),
      owner_id: input.ownerId || '',
      source_lead_id: input.sourceLeadId || null,
      tags: Array.isArray(input.tags) ? input.tags : [],
      created_at: now,
      updated_at: now
    };

    if (db.mode === 'memory') {
      const dup = [...memCustomers.values()].find((c) => c.email === record.email);
      if (dup) return { duplicate: true, customer: mapRow(dup) };
      memCustomers.set(record.id, record);
      await refreshStageMetrics();
      return { duplicate: false, customer: mapRow(record) };
    }

    const existing = await db.query('SELECT * FROM customers WHERE email = $1', [record.email]);
    if (existing.rows[0]) {
      return { duplicate: true, customer: mapRow(existing.rows[0]) };
    }

    const { rows } = await db.query(
      `INSERT INTO customers (id, name, email, phone, company, industry, stage, lifetime_value, owner_id, source_lead_id, tags, created_at, updated_at)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::jsonb,$12,$13) RETURNING *`,
      [
        record.id,
        record.name,
        record.email,
        record.phone,
        record.company,
        record.industry,
        record.stage,
        record.lifetime_value,
        record.owner_id,
        record.source_lead_id,
        JSON.stringify(record.tags),
        record.created_at,
        record.updated_at
      ]
    );
    await refreshStageMetrics();
    return { duplicate: false, customer: mapRow(rows[0]) };
  }

  // Subscribe to Kafka: auto-create customer on lead.converted & update LTV on deal.won
  await eventBus.subscribe({
    groupId: 'customer-service-group',
    topics: [CRM_TOPICS.LEAD, CRM_TOPICS.DEAL],
    onEvent: async (_topic, envelope) => {
      if (envelope.eventType === 'lead.converted') {
        const p = envelope.payload || {};
        if (!p.email || !p.name) return;
        const { duplicate, customer } = await createCustomerRecord({
          name: p.name,
          email: p.email,
          phone: p.phone,
          company: p.company,
          industry: p.industry || 'Technology',
          stage: 'active',
          ownerId: p.assignedTo || '',
          sourceLeadId: p.leadId,
          tags: ['converted-lead', p.source || 'web']
        });

        if (!duplicate) {
          logger.info('Auto-created customer from converted lead', {
            leadId: p.leadId,
            customerId: customer.id
          });
          await eventBus.publish(
            CRM_TOPICS.CUSTOMER,
            'customer.created',
            { ...customer, autoCreatedFromLead: true },
            { key: customer.id, correlationId: envelope.correlationId }
          );
        }
      } else if (envelope.eventType === 'deal.won') {
        const { customerId, value } = envelope.payload || {};
        if (!customerId || !value) return;
        const now = new Date().toISOString();
        if (db.mode === 'memory') {
          const rec = memCustomers.get(customerId);
          if (rec) {
            rec.lifetime_value = Number(rec.lifetime_value) + Number(value);
            if (rec.lifetime_value >= 50000) rec.stage = 'vip';
            else if (rec.stage === 'prospect') rec.stage = 'active';
            rec.updated_at = now;
            await refreshStageMetrics();
          }
        } else {
          await db.query(
            `UPDATE customers
             SET lifetime_value = lifetime_value + $1,
                 stage = CASE WHEN lifetime_value + $1 >= 50000 THEN 'vip' WHEN stage = 'prospect' THEN 'active' ELSE stage END,
                 updated_at = $2
             WHERE id = $3`,
            [Number(value), now, customerId]
          );
          await refreshStageMetrics();
        }
      }
    }
  });

  await refreshStageMetrics();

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

  app.get('/api/customers', requireAuth, async (req, res, next) => {
    try {
      const { stage, search } = req.query;
      let items;
      if (db.mode === 'memory') {
        items = [...memCustomers.values()].map(mapRow);
        if (stage) items = items.filter((c) => c.stage === stage);
        if (search) {
          const q = String(search).toLowerCase();
          items = items.filter(
            (c) =>
              c.name.toLowerCase().includes(q) ||
              c.email.toLowerCase().includes(q) ||
              c.company.toLowerCase().includes(q)
          );
        }
        items.sort((a, b) => b.createdAt.localeCompare(a.createdAt));
      } else {
        const clauses = [];
        const params = [];
        if (stage) {
          params.push(stage);
          clauses.push(`stage = $${params.length}`);
        }
        if (search) {
          params.push(`%${search}%`);
          clauses.push(`(name ILIKE $${params.length} OR email ILIKE $${params.length} OR company ILIKE $${params.length})`);
        }
        const where = clauses.length ? `WHERE ${clauses.join(' AND ')}` : '';
        const { rows } = await db.query(`SELECT * FROM customers ${where} ORDER BY created_at DESC`, params);
        items = rows.map(mapRow);
      }
      res.json({ data: items, total: items.length });
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/customers/:id', requireAuth, async (req, res, next) => {
    try {
      let row;
      if (db.mode === 'memory') {
        row = memCustomers.get(req.params.id);
      } else {
        const { rows } = await db.query('SELECT * FROM customers WHERE id = $1', [req.params.id]);
        row = rows[0];
      }
      if (!row) return res.status(404).json({ error: 'Customer not found' });
      res.json({ data: mapRow(row) });
    } catch (err) {
      next(err);
    }
  });

  app.post('/api/customers', requireAuth, async (req, res, next) => {
    try {
      const { name, email } = req.body || {};
      if (!name || !email) {
        return res.status(400).json({ error: 'name and email are required' });
      }
      const { duplicate, customer } = await createCustomerRecord({
        ...req.body,
        ownerId: req.body.ownerId || req.user.sub
      });
      if (duplicate) {
        return res.status(409).json({ error: 'Customer with this email already exists', data: customer });
      }

      await eventBus.publish(CRM_TOPICS.CUSTOMER, 'customer.created', customer, {
        key: customer.id,
        correlationId: req.correlationId
      });

      res.status(201).json({ data: customer });
    } catch (err) {
      next(err);
    }
  });

  app.put('/api/customers/:id', requireAuth, async (req, res, next) => {
    try {
      let existing;
      if (db.mode === 'memory') {
        existing = memCustomers.get(req.params.id);
      } else {
        const { rows } = await db.query('SELECT * FROM customers WHERE id = $1', [req.params.id]);
        existing = rows[0];
      }
      if (!existing) return res.status(404).json({ error: 'Customer not found' });

      const prevStage = existing.stage;
      const now = new Date().toISOString();
      const nextStage = req.body.stage && VALID_STAGES.includes(req.body.stage) ? req.body.stage : existing.stage;

      let updated;
      if (db.mode === 'memory') {
        Object.assign(existing, {
          name: req.body.name ?? existing.name,
          phone: req.body.phone ?? existing.phone,
          company: req.body.company ?? existing.company,
          industry: req.body.industry ?? existing.industry,
          stage: nextStage,
          lifetime_value: req.body.lifetimeValue !== undefined ? Number(req.body.lifetimeValue) : existing.lifetime_value,
          tags: Array.isArray(req.body.tags) ? req.body.tags : existing.tags,
          updated_at: now
        });
        updated = mapRow(existing);
      } else {
        const { rows } = await db.query(
          `UPDATE customers SET name=$1, phone=$2, company=$3, industry=$4, stage=$5, lifetime_value=$6, tags=$7::jsonb, updated_at=$8
           WHERE id=$9 RETURNING *`,
          [
            req.body.name ?? existing.name,
            req.body.phone ?? existing.phone,
            req.body.company ?? existing.company,
            req.body.industry ?? existing.industry,
            nextStage,
            req.body.lifetimeValue !== undefined ? Number(req.body.lifetimeValue) : existing.lifetime_value,
            JSON.stringify(Array.isArray(req.body.tags) ? req.body.tags : existing.tags),
            now,
            req.params.id
          ]
        );
        updated = mapRow(rows[0]);
      }

      await refreshStageMetrics();
      await eventBus.publish(CRM_TOPICS.CUSTOMER, 'customer.updated', updated, {
        key: updated.id,
        correlationId: req.correlationId
      });

      if (prevStage !== updated.stage) {
        await eventBus.publish(
          CRM_TOPICS.CUSTOMER,
          'customer.stage_changed',
          { customerId: updated.id, name: updated.name, previousStage: prevStage, newStage: updated.stage },
          { key: updated.id, correlationId: req.correlationId }
        );
      }

      res.json({ data: updated });
    } catch (err) {
      next(err);
    }
  });

  app.delete('/api/customers/:id', requireAuth, async (req, res, next) => {
    try {
      let existing;
      if (db.mode === 'memory') {
        existing = memCustomers.get(req.params.id);
        if (existing) memCustomers.delete(req.params.id);
      } else {
        const { rows } = await db.query('DELETE FROM customers WHERE id = $1 RETURNING *', [req.params.id]);
        existing = rows[0];
      }
      if (!existing) return res.status(404).json({ error: 'Customer not found' });

      await refreshStageMetrics();
      await eventBus.publish(
        CRM_TOPICS.CUSTOMER,
        'customer.deleted',
        { customerId: existing.id, email: existing.email },
        { key: existing.id, correlationId: req.correlationId }
      );

      res.json({ deleted: true, id: existing.id });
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
