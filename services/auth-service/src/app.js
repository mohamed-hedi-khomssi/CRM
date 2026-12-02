import crypto from 'node:crypto';
import express from 'express';
import cors from 'cors';
import {
  createLogger,
  createMetrics,
  createDatabase,
  KafkaEventBus,
  CRM_TOPICS,
  signToken,
  verifyToken,
  requireAuth,
  requireRole,
  correlationMiddleware,
  errorHandler
} from '@pulsecrm/shared';

const SERVICE_NAME = 'auth-service';

const SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS users (
  id UUID PRIMARY KEY,
  email VARCHAR(255) UNIQUE NOT NULL,
  password_hash TEXT NOT NULL,
  full_name VARCHAR(255) NOT NULL,
  role VARCHAR(50) NOT NULL DEFAULT 'sales_rep',
  team VARCHAR(100) DEFAULT 'General',
  active BOOLEAN NOT NULL DEFAULT TRUE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
`;

function hashPassword(password) {
  const salt = crypto.randomBytes(16).toString('hex');
  const derived = crypto.scryptSync(password, salt, 64).toString('hex');
  return `${salt}:${derived}`;
}

function verifyPassword(password, storedHash) {
  const [salt, key] = storedHash.split(':');
  const derived = crypto.scryptSync(password, salt, 64);
  const keyBuf = Buffer.from(key, 'hex');
  if (derived.length !== keyBuf.length) return false;
  return crypto.timingSafeEqual(derived, keyBuf);
}

function sanitizeUser(u) {
  return {
    id: u.id,
    email: u.email,
    fullName: u.full_name ?? u.fullName,
    role: u.role,
    team: u.team,
    active: u.active,
    createdAt: u.created_at ?? u.createdAt,
    updatedAt: u.updated_at ?? u.updatedAt
  };
}

export async function createAuthService(config = {}) {
  const logger = createLogger(SERVICE_NAME);
  const metrics = createMetrics(SERVICE_NAME);
  const db = createDatabase({ connectionString: config.databaseUrl, logger });
  const eventBus = new KafkaEventBus({ serviceName: SERVICE_NAME, logger, metrics });

  const loginAttemptsCounter = new metrics.client.Counter({
    name: 'crm_auth_login_attempts_total',
    help: 'Total login attempts',
    labelNames: ['outcome'],
    registers: [metrics.register]
  });

  const registeredUsersGauge = new metrics.client.Gauge({
    name: 'crm_auth_users_total',
    help: 'Total registered CRM users',
    registers: [metrics.register]
  });

  await db.init(SCHEMA_SQL);
  await eventBus.connectProducer();

  const memUsers = new Map();

  async function findByEmail(email) {
    const normalized = email.trim().toLowerCase();
    if (db.mode === 'memory') {
      return [...memUsers.values()].find((u) => u.email === normalized) || null;
    }
    const { rows } = await db.query('SELECT * FROM users WHERE email = $1', [normalized]);
    return rows[0] || null;
  }

  async function findById(id) {
    if (db.mode === 'memory') return memUsers.get(id) || null;
    const { rows } = await db.query('SELECT * FROM users WHERE id = $1', [id]);
    return rows[0] || null;
  }

  async function listUsers() {
    if (db.mode === 'memory') return [...memUsers.values()].map(sanitizeUser);
    const { rows } = await db.query('SELECT * FROM users ORDER BY created_at DESC');
    return rows.map(sanitizeUser);
  }

  async function createUser({ email, password, fullName, role = 'sales_rep', team = 'General' }) {
    const now = new Date().toISOString();
    const record = {
      id: crypto.randomUUID(),
      email: email.trim().toLowerCase(),
      password_hash: hashPassword(password),
      full_name: fullName.trim(),
      role,
      team,
      active: true,
      created_at: now,
      updated_at: now
    };

    if (db.mode === 'memory') {
      memUsers.set(record.id, record);
      registeredUsersGauge.set(memUsers.size);
      return sanitizeUser(record);
    }

    const { rows } = await db.query(
      `INSERT INTO users (id, email, password_hash, full_name, role, team, active, created_at, updated_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) RETURNING *`,
      [
        record.id,
        record.email,
        record.password_hash,
        record.full_name,
        record.role,
        record.team,
        record.active,
        record.created_at,
        record.updated_at
      ]
    );
    const countRes = await db.query('SELECT COUNT(*)::int AS total FROM users');
    registeredUsersGauge.set(countRes.rows[0].total);
    return sanitizeUser(rows[0]);
  }

  // Seed default admin user if not present
  const defaultAdminEmail = process.env.DEFAULT_ADMIN_EMAIL || 'admin@pulsecrm.io';
  const defaultAdminPass = process.env.DEFAULT_ADMIN_PASSWORD || 'Admin123!';
  const existingAdmin = await findByEmail(defaultAdminEmail);
  if (!existingAdmin) {
    await createUser({
      email: defaultAdminEmail,
      password: defaultAdminPass,
      fullName: 'PulseCRM Admin',
      role: 'admin',
      team: 'Platform'
    });
    logger.info('Seeded default admin account', { email: defaultAdminEmail });
  }

  const app = express();
  app.use(cors());
  app.use(express.json());
  app.use(correlationMiddleware);
  app.use(metrics.metricsMiddleware);

  app.get('/health', async (_req, res) => {
    const dbOk = await db.healthCheck();
    const kafkaOk = eventBus.isHealthy();
    const status = dbOk && kafkaOk ? 'healthy' : 'degraded';
    res.status(dbOk ? 200 : 503).json({
      service: SERVICE_NAME,
      status,
      dependencies: { database: dbOk ? 'up' : 'down', kafka: kafkaOk ? 'up' : 'down' },
      timestamp: new Date().toISOString()
    });
  });

  app.get('/metrics', metrics.metricsHandler);

  app.post('/api/auth/register', async (req, res, next) => {
    try {
      const { email, password, fullName, role = 'sales_rep', team = 'Sales' } = req.body || {};
      if (!email || !password || !fullName) {
        return res.status(400).json({ error: 'email, password, and fullName are required' });
      }
      if (password.length < 6) {
        return res.status(400).json({ error: 'password must be at least 6 characters' });
      }
      const allowedRoles = ['admin', 'manager', 'sales_rep'];
      if (!allowedRoles.includes(role)) {
        return res.status(400).json({ error: `role must be one of: ${allowedRoles.join(', ')}` });
      }
      const existing = await findByEmail(email);
      if (existing) {
        return res.status(409).json({ error: 'User with this email already exists' });
      }

      const user = await createUser({ email, password, fullName, role, team });
      const token = signToken({ sub: user.id, email: user.email, role: user.role, fullName: user.fullName });

      await eventBus.publish(
        CRM_TOPICS.AUTH,
        'user.registered',
        { userId: user.id, email: user.email, fullName: user.fullName, role: user.role, team: user.team },
        { key: user.id, correlationId: req.correlationId }
      );

      res.status(201).json({ user, token });
    } catch (err) {
      next(err);
    }
  });

  app.post('/api/auth/login', async (req, res, next) => {
    try {
      const { email, password } = req.body || {};
      if (!email || !password) {
        loginAttemptsCounter.inc({ outcome: 'invalid_input' });
        return res.status(400).json({ error: 'email and password are required' });
      }

      const record = await findByEmail(email);
      if (!record || !record.active || !verifyPassword(password, record.password_hash)) {
        loginAttemptsCounter.inc({ outcome: 'failed' });
        return res.status(401).json({ error: 'Invalid email or password' });
      }

      const user = sanitizeUser(record);
      const token = signToken({ sub: user.id, email: user.email, role: user.role, fullName: user.fullName });
      loginAttemptsCounter.inc({ outcome: 'success' });

      await eventBus.publish(
        CRM_TOPICS.AUTH,
        'user.logged_in',
        { userId: user.id, email: user.email, role: user.role },
        { key: user.id, correlationId: req.correlationId }
      );

      res.json({ user, token });
    } catch (err) {
      next(err);
    }
  });

  app.post('/api/auth/verify', (req, res) => {
    const token = req.body?.token || (req.headers.authorization || '').replace(/^Bearer\s+/i, '');
    if (!token) {
      return res.status(400).json({ valid: false, error: 'Token is required' });
    }
    try {
      const claims = verifyToken(token);
      return res.json({ valid: true, claims });
    } catch (err) {
      return res.status(401).json({ valid: false, error: err.message });
    }
  });

  app.get('/api/auth/me', requireAuth, async (req, res, next) => {
    try {
      const user = await findById(req.user.sub);
      if (!user) return res.status(404).json({ error: 'User not found' });
      res.json({ user: sanitizeUser(user) });
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/auth/users', requireAuth, async (_req, res, next) => {
    try {
      const users = await listUsers();
      res.json({ data: users, total: users.length });
    } catch (err) {
      next(err);
    }
  });

  app.patch('/api/auth/users/:id/role', requireAuth, requireRole('admin', 'manager'), async (req, res, next) => {
    try {
      const { role } = req.body || {};
      const allowedRoles = ['admin', 'manager', 'sales_rep'];
      if (!allowedRoles.includes(role)) {
        return res.status(400).json({ error: `role must be one of: ${allowedRoles.join(', ')}` });
      }
      const existing = await findById(req.params.id);
      if (!existing) return res.status(404).json({ error: 'User not found' });

      let updated;
      const now = new Date().toISOString();
      if (db.mode === 'memory') {
        existing.role = role;
        existing.updated_at = now;
        updated = sanitizeUser(existing);
      } else {
        const { rows } = await db.query(
          'UPDATE users SET role = $1, updated_at = $2 WHERE id = $3 RETURNING *',
          [role, now, req.params.id]
        );
        updated = sanitizeUser(rows[0]);
      }

      await eventBus.publish(
        CRM_TOPICS.AUTH,
        'user.role_updated',
        { userId: updated.id, previousRole: existing.role, newRole: role, updatedBy: req.user.sub },
        { key: updated.id, correlationId: req.correlationId }
      );

      res.json({ user: updated });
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
