import crypto from 'node:crypto';

export { createLogger } from './logger.js';
export { createMetrics } from './metrics.js';
export { KafkaEventBus, CRM_TOPICS } from './kafka.js';
export { createDatabase } from './db.js';
export { signToken, verifyToken, requireAuth, optionalAuth, requireRole } from './auth.js';

export function correlationMiddleware(req, res, next) {
  const correlationId = req.headers['x-correlation-id'] || crypto.randomUUID();
  req.correlationId = correlationId;
  res.setHeader('X-Correlation-Id', correlationId);
  next();
}

export function errorHandler(logger) {
  return (err, req, res, _next) => {
    logger.error('Unhandled HTTP error', {
      correlationId: req.correlationId,
      method: req.method,
      path: req.path,
      error: err.message
    });
    res.status(err.status || 500).json({
      error: err.message || 'Internal Server Error',
      correlationId: req.correlationId
    });
  };
}
