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

const SERVICE_NAME = 'lead-service';
const VALID_STATUSES = ['new', 'contacted', 'qualified', 'converted', 'disqualified'];

const SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS leads (
  id UUID PRIMARY KEY,
  name VARCHAR(255) NOT NULL,
  email VARCHAR(255) NOT NULL,
  phone VARCHAR(50) DEFAULT '',
  company VARCHAR(255) DEFAULT '',
  industry VARCHAR(120) DEFAULT 'Technology',
  source VARCHAR(100) NOT NULL DEFAULT 'web',
  estimated_budget NUMERIC(14, 2) NOT NULL DEFAULT 0,
  score INTEGER NOT NULL DEFAULT 0,
  status VARCHAR(50) NOT NULL DEFAULT 'new',
  assigned_to VARCHAR(100) DEFAULT '',
  notes TEXT DEFAULT '',
  converted_at TIMESTAMPTZ DEFAULT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
`;

function calculateLeadScore({ source, estimatedBudget = 0, company = '', phone = '' }) {
  let score = 20;
  const sourceWeights = {
    referral: 30,
    partner: 25,
    inbound_demo: 28,
    web: 15,
    event: 20,
    outbound: 10
  };
  score += sourceWeights[source] ?? 10;
  const budget = Number(estimatedBudget || 0);
  if (budget >= 100000) score += 35;
  else if (budget >= 25000) score += 25;
  else if (budget >= 5000) score += 15;
  else if (budget > 0) score += 5;

  if (company.trim()) score += 8;
  if (phone.trim()) score += 7;
  return Math.min(100, score);
}

function mapRow(r) {
  return {
    id: r.id,
    name: r.name,
    email: r.email,
    phone: r.phone || '',
    company: r.company || '',
    industry: r.industry || 'Technology',
    source: r.source,
    estimatedBudget: Number(r.estimated_budget ?? r.estimatedBudget ?? 0),
    score: Number(r.score ?? 0),
    status: r.status,
    assignedTo: r.assigned_to ?? r.assignedTo ?? '',
    notes: r.notes || '',
    convertedAt: r.converted_at ?? r.convertedAt ?? null,
    createdAt: r.created_at ?? r.createdAt,
    updatedAt: r.updated_at ?? r.updatedAt
  };
}

export async function createLeadService(config = {}) {
  const logger = createLogger(SERVICE_NAME);
  const metrics = createMetrics(SERVICE_NAME);
  const db = createDatabase({ connectionString: config.databaseUrl, logger });
  const eventBus = new KafkaEventBus({ serviceName: SERVICE_NAME, logger, metrics });

  const leadsGauge = new metrics.client.Gauge({
    name: 'crm_leads_total',
    help: 'Current count of leads by status',
    labelNames: ['status'],
    registers: [metrics.register]
  });

  const leadConversionsCounter = new metrics.client.Counter({
    name: 'crm_lead_conversions_total',
    help: 'Total leads converted to customers',
    labelNames: ['source'],
    registers: [metrics.register]
  });

  const leadScoreHistogram = new metrics.client.Histogram({
    name: 'crm_lead_score_distribution',
    help: 'Distribution of calculated lead scores',
    buckets: [20, 40, 60, 75, 90, 100],
    registers: [metrics.register]
  });

  await db.init(SCHEMA_SQL);
  await eventBus.connectProducer();

  const memLeads = new Map();

  async function refreshStatusMetrics() {
    const counts = Object.fromEntries(VALID_STATUSES.map((s) => [s, 0]));
    if (db.mode === 'memory') {
      for (const l of memLeads.values()) counts[l.status] = (counts[l.status] || 0) + 1;
    } else {
      const { rows } = await db.query('SELECT status, COUNT(*)::int AS total FROM leads GROUP BY status');
      for (const r of rows) counts[r.status] = r.total;
    }
    for (const [status, total] of Object.entries(counts)) {
      leadsGauge.set({ status }, total);
    }
  }

  await refreshStatusMetrics();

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

  app.get('/api/leads', requireAuth, async (req, res, next) => {
    try {
      const { status, minScore, source } = req.query;
      let items;
      if (db.mode === 'memory') {
        items = [...memLeads.values()].map(mapRow);
        if (status) items = items.filter((l) => l.status === status);
        if (source) items = items.filter((l) => l.source === source);
        if (minScore) items = items.filter((l) => l.score >= Number(minScore));
        items.sort((a, b) => b.score - a.score || b.createdAt.localeCompare(a.createdAt));
      } else {
        const clauses = [];
        const params = [];
        if (status) {
          params.push(status);
          clauses.push(`status = $${params.length}`);
        }
        if (source) {
          params.push(source);
          clauses.push(`source = $${params.length}`);
        }
        if (minScore) {
          params.push(Number(minScore));
          clauses.push(`score >= $${params.length}`);
        }
        const where = clauses.length ? `WHERE ${clauses.join(' AND ')}` : '';
        const { rows } = await db.query(`SELECT * FROM leads ${where} ORDER BY score DESC, created_at DESC`, params);
        items = rows.map(mapRow);
      }
      res.json({ data: items, total: items.length });
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/leads/:id', requireAuth, async (req, res, next) => {
    try {
      let row;
      if (db.mode === 'memory') row = memLeads.get(req.params.id);
      else {
        const { rows } = await db.query('SELECT * FROM leads WHERE id = $1', [req.params.id]);
        row = rows[0];
      }
      if (!row) return res.status(404).json({ error: 'Lead not found' });
      res.json({ data: mapRow(row) });
    } catch (err) {
      next(err);
    }
  });

  app.post('/api/leads', requireAuth, async (req, res, next) => {
    try {
      const { name, email, phone = '', company = '', industry = 'Technology', source = 'web', estimatedBudget = 0, assignedTo, notes = '' } = req.body || {};
      if (!name || !email) {
        return res.status(400).json({ error: 'name and email are required' });
      }

      const now = new Date().toISOString();
      const score = calculateLeadScore({ source, estimatedBudget, company, phone });
      const record = {
        id: crypto.randomUUID(),
        name: name.trim(),
        email: email.trim().toLowerCase(),
        phone,
        company,
        industry,
        source,
        estimated_budget: Number(estimatedBudget || 0),
        score,
        status: 'new',
        assigned_to: assignedTo || req.user.sub,
        notes,
        converted_at: null,
        created_at: now,
        updated_at: now
      };

      let lead;
      if (db.mode === 'memory') {
        memLeads.set(record.id, record);
        lead = mapRow(record);
      } else {
        const { rows } = await db.query(
          `INSERT INTO leads (id, name, email, phone, company, industry, source, estimated_budget, score, status, assigned_to, notes, converted_at, created_at, updated_at)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15) RETURNING *`,
          [
            record.id,
            record.name,
            record.email,
            record.phone,
            record.company,
            record.industry,
            record.source,
            record.estimated_budget,
            record.score,
            record.status,
            record.assigned_to,
            record.notes,
            record.converted_at,
            record.created_at,
            record.updated_at
          ]
        );
        lead = mapRow(rows[0]);
      }

      leadScoreHistogram.observe(lead.score);
      await refreshStatusMetrics();

      await eventBus.publish(CRM_TOPICS.LEAD, 'lead.created', lead, {
        key: lead.id,
        correlationId: req.correlationId
      });

      if (lead.score >= 80) {
        await eventBus.publish(
          CRM_TOPICS.LEAD,
          'lead.high_score',
          { leadId: lead.id, name: lead.name, company: lead.company, score: lead.score, estimatedBudget: lead.estimatedBudget },
          { key: lead.id, correlationId: req.correlationId }
        );
      }

      res.status(201).json({ data: lead });
    } catch (err) {
      next(err);
    }
  });

  app.patch('/api/leads/:id', requireAuth, async (req, res, next) => {
    try {
      let existing;
      if (db.mode === 'memory') existing = memLeads.get(req.params.id);
      else {
        const { rows } = await db.query('SELECT * FROM leads WHERE id = $1', [req.params.id]);
        existing = rows[0];
      }
      if (!existing) return res.status(404).json({ error: 'Lead not found' });

      const nextStatus = req.body.status && VALID_STATUSES.includes(req.body.status) ? req.body.status : existing.status;
      const nextBudget = req.body.estimatedBudget !== undefined ? Number(req.body.estimatedBudget) : Number(existing.estimated_budget);
      const nextSource = req.body.source ?? existing.source;
      const nextCompany = req.body.company ?? existing.company;
      const nextPhone = req.body.phone ?? existing.phone;
      const nextScore = req.body.score !== undefined
        ? Math.max(0, Math.min(100, Number(req.body.score)))
        : calculateLeadScore({ source: nextSource, estimatedBudget: nextBudget, company: nextCompany, phone: nextPhone });
      const now = new Date().toISOString();

      let updated;
      if (db.mode === 'memory') {
        Object.assign(existing, {
          name: req.body.name ?? existing.name,
          phone: nextPhone,
          company: nextCompany,
          industry: req.body.industry ?? existing.industry,
          source: nextSource,
          estimated_budget: nextBudget,
          score: nextScore,
          status: nextStatus,
          assigned_to: req.body.assignedTo ?? existing.assigned_to,
          notes: req.body.notes ?? existing.notes,
          updated_at: now
        });
        updated = mapRow(existing);
      } else {
        const { rows } = await db.query(
          `UPDATE leads SET name=$1, phone=$2, company=$3, industry=$4, source=$5, estimated_budget=$6, score=$7, status=$8, assigned_to=$9, notes=$10, updated_at=$11
           WHERE id=$12 RETURNING *`,
          [
            req.body.name ?? existing.name,
            nextPhone,
            nextCompany,
            req.body.industry ?? existing.industry,
            nextSource,
            nextBudget,
            nextScore,
            nextStatus,
            req.body.assignedTo ?? existing.assigned_to,
            req.body.notes ?? existing.notes,
            now,
            req.params.id
          ]
        );
        updated = mapRow(rows[0]);
      }

      await refreshStatusMetrics();
      await eventBus.publish(CRM_TOPICS.LEAD, 'lead.updated', updated, {
        key: updated.id,
        correlationId: req.correlationId
      });

      res.json({ data: updated });
    } catch (err) {
      next(err);
    }
  });

  app.post('/api/leads/:id/convert', requireAuth, async (req, res, next) => {
    try {
      let existing;
      if (db.mode === 'memory') existing = memLeads.get(req.params.id);
      else {
        const { rows } = await db.query('SELECT * FROM leads WHERE id = $1', [req.params.id]);
        existing = rows[0];
      }
      if (!existing) return res.status(404).json({ error: 'Lead not found' });
      if (existing.status === 'converted') {
        return res.status(409).json({ error: 'Lead is already converted', data: mapRow(existing) });
      }

      const now = new Date().toISOString();
      const dealValue = Number(req.body?.dealValue ?? existing.estimated_budget ?? 10000);
      const createDeal = req.body?.createDeal !== false;

      let converted;
      if (db.mode === 'memory') {
        existing.status = 'converted';
        existing.converted_at = now;
        existing.updated_at = now;
        converted = mapRow(existing);
      } else {
        const { rows } = await db.query(
          `UPDATE leads SET status='converted', converted_at=$1, updated_at=$1 WHERE id=$2 RETURNING *`,
          [now, req.params.id]
        );
        converted = mapRow(rows[0]);
      }

      leadConversionsCounter.inc({ source: converted.source });
      await refreshStatusMetrics();

      await eventBus.publish(
        CRM_TOPICS.LEAD,
        'lead.converted',
        {
          leadId: converted.id,
          name: converted.name,
          email: converted.email,
          phone: converted.phone,
          company: converted.company,
          industry: converted.industry,
          source: converted.source,
          score: converted.score,
          assignedTo: converted.assignedTo,
          createDeal,
          dealTitle: req.body?.dealTitle || `${converted.company || converted.name} Expansion Opportunity`,
          dealValue
        },
        { key: converted.id, correlationId: req.correlationId }
      );

      res.json({
        message: 'Lead converted; customer and pipeline events published via Kafka',
        data: converted
      });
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
