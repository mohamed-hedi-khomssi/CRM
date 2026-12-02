import path from 'node:path';
import { fileURLToPath } from 'node:url';
import express from 'express';
import cors from 'cors';
import {
  createLogger,
  createMetrics,
  correlationMiddleware,
  errorHandler
} from '@pulsecrm/shared';

const SERVICE_NAME = 'api-gateway';
const __dirname = path.dirname(fileURLToPath(import.meta.url));

export function createApiGateway(config = {}) {
  const logger = createLogger(SERVICE_NAME);
  const metrics = createMetrics(SERVICE_NAME);

  const upstreams = {
    auth: config.authUrl || process.env.AUTH_SERVICE_URL || 'http://auth-service:3001',
    customer: config.customerUrl || process.env.CUSTOMER_SERVICE_URL || 'http://customer-service:3002',
    lead: config.leadUrl || process.env.LEAD_SERVICE_URL || 'http://lead-service:3003',
    deal: config.dealUrl || process.env.DEAL_SERVICE_URL || 'http://deal-service:3004',
    analytics: config.analyticsUrl || process.env.ANALYTICS_SERVICE_URL || 'http://notification-analytics-service:3005'
  };

  const proxyErrorsCounter = new metrics.client.Counter({
    name: 'crm_gateway_proxy_errors_total',
    help: 'Total upstream proxy errors at the API gateway',
    labelNames: ['upstream'],
    registers: [metrics.register]
  });

  const rateLimitedCounter = new metrics.client.Counter({
    name: 'crm_gateway_rate_limited_total',
    help: 'Total requests rejected by API gateway rate limiter',
    registers: [metrics.register]
  });

  // Simple sliding-window rate limiter per IP
  const rateLimitWindowMs = Number(process.env.RATE_LIMIT_WINDOW_MS || 60000);
  const rateLimitMax = Number(process.env.RATE_LIMIT_MAX || 300);
  const buckets = new Map();

  function rateLimiter(req, res, next) {
    if (req.path === '/health' || req.path === '/metrics') return next();
    const key = req.ip || req.socket.remoteAddress || 'unknown';
    const now = Date.now();
    const entry = buckets.get(key) || { count: 0, resetAt: now + rateLimitWindowMs };
    if (now > entry.resetAt) {
      entry.count = 0;
      entry.resetAt = now + rateLimitWindowMs;
    }
    entry.count += 1;
    buckets.set(key, entry);

    res.setHeader('X-RateLimit-Limit', String(rateLimitMax));
    res.setHeader('X-RateLimit-Remaining', String(Math.max(0, rateLimitMax - entry.count)));

    if (entry.count > rateLimitMax) {
      rateLimitedCounter.inc();
      return res.status(429).json({ error: 'Rate limit exceeded. Please retry later.' });
    }
    next();
  }

  function proxyTo(upstreamKey) {
    return async (req, res) => {
      const targetBase = upstreams[upstreamKey];
      const targetUrl = `${targetBase}${req.originalUrl}`;
      const headers = {
        'x-correlation-id': req.correlationId,
        'x-forwarded-for': req.ip || ''
      };
      if (req.headers.authorization) headers.authorization = req.headers.authorization;
      if (req.headers['content-type']) headers['content-type'] = req.headers['content-type'];

      const hasBody = !['GET', 'HEAD'].includes(req.method);
      const body = hasBody && req.body && Object.keys(req.body).length > 0
        ? JSON.stringify(req.body)
        : undefined;

      try {
        const upstreamRes = await fetch(targetUrl, {
          method: req.method,
          headers,
          body,
          signal: AbortSignal.timeout(15000)
        });

        const contentType = upstreamRes.headers.get('content-type') || 'application/json';
        const text = await upstreamRes.text();
        res.status(upstreamRes.status).set('Content-Type', contentType).send(text);
      } catch (err) {
        proxyErrorsCounter.inc({ upstream: upstreamKey });
        logger.error('Upstream request failed', {
          upstream: upstreamKey,
          targetUrl,
          correlationId: req.correlationId,
          error: err.message
        });
        res.status(502).json({
          error: `Upstream service (${upstreamKey}) unavailable`,
          correlationId: req.correlationId
        });
      }
    };
  }

  const app = express();
  app.use(cors());
  app.use(express.json({ limit: '2mb' }));
  app.use(correlationMiddleware);
  app.use(metrics.metricsMiddleware);
  app.use(rateLimiter);

  app.get('/health', (_req, res) => {
    res.json({
      service: SERVICE_NAME,
      status: 'healthy',
      timestamp: new Date().toISOString()
    });
  });

  app.get('/health/all', async (_req, res) => {
    const entries = await Promise.all(
      Object.entries(upstreams).map(async ([name, url]) => {
        try {
          const r = await fetch(`${url}/health`, { signal: AbortSignal.timeout(3000) });
          const data = await r.json();
          return [name, { reachable: true, statusCode: r.status, ...data }];
        } catch (err) {
          return [name, { reachable: false, status: 'down', error: err.message }];
        }
      })
    );

    const services = Object.fromEntries(entries);
    const allHealthy = Object.values(services).every((s) => s.reachable && s.statusCode === 200);
    res.status(allHealthy ? 200 : 207).json({
      gateway: 'healthy',
      overall: allHealthy ? 'healthy' : 'degraded',
      services,
      timestamp: new Date().toISOString()
    });
  });

  app.get('/metrics', metrics.metricsHandler);

  // Route prefixes to the 5 downstream CRM microservices
  app.use('/api/auth', proxyTo('auth'));
  app.use('/api/customers', proxyTo('customer'));
  app.use('/api/leads', proxyTo('lead'));
  app.use('/api/deals', proxyTo('deal'));
  app.use('/api/notifications', proxyTo('analytics'));
  app.use('/api/analytics', proxyTo('analytics'));

  // Serve lightweight CRM Web UI
  app.use(express.static(path.join(__dirname, '..', 'public')));

  app.use(errorHandler(logger));

  return {
    app,
    logger,
    async close() {}
  };
}
