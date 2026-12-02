import client from 'prom-client';

export function createMetrics(serviceName) {
  const register = new client.Registry();
  register.setDefaultLabels({ service: serviceName });

  client.collectDefaultMetrics({
    register,
    prefix: 'crm_nodejs_'
  });

  const httpRequestsTotal = new client.Counter({
    name: 'crm_http_requests_total',
    help: 'Total number of HTTP requests handled by the service',
    labelNames: ['method', 'route', 'status_code'],
    registers: [register]
  });

  const httpRequestDuration = new client.Histogram({
    name: 'crm_http_request_duration_seconds',
    help: 'HTTP request duration in seconds',
    labelNames: ['method', 'route', 'status_code'],
    buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
    registers: [register]
  });

  const httpInFlight = new client.Gauge({
    name: 'crm_http_requests_in_flight',
    help: 'Current number of in-flight HTTP requests',
    registers: [register]
  });

  const kafkaEventsProduced = new client.Counter({
    name: 'crm_kafka_events_produced_total',
    help: 'Total Kafka events produced by this service',
    labelNames: ['topic', 'event_type', 'status'],
    registers: [register]
  });

  const kafkaEventsConsumed = new client.Counter({
    name: 'crm_kafka_events_consumed_total',
    help: 'Total Kafka events consumed by this service',
    labelNames: ['topic', 'event_type', 'status'],
    registers: [register]
  });

  const kafkaEventProcessingDuration = new client.Histogram({
    name: 'crm_kafka_event_processing_seconds',
    help: 'Duration of Kafka event processing in seconds',
    labelNames: ['topic', 'event_type'],
    buckets: [0.005, 0.01, 0.05, 0.1, 0.5, 1, 5],
    registers: [register]
  });

  function metricsMiddleware(req, res, next) {
    if (req.path === '/metrics') return next();

    const start = process.hrtime.bigint();
    httpInFlight.inc();

    res.on('finish', () => {
      httpInFlight.dec();
      const durationSec = Number(process.hrtime.bigint() - start) / 1e9;
      const route = req.route?.path
        ? `${req.baseUrl || ''}${req.route.path}`
        : normalizePath(req.path);
      const labels = {
        method: req.method,
        route,
        status_code: String(res.statusCode)
      };
      httpRequestsTotal.inc(labels);
      httpRequestDuration.observe(labels, durationSec);
    });

    next();
  }

  async function metricsHandler(_req, res) {
    res.set('Content-Type', register.contentType);
    res.end(await register.metrics());
  }

  return {
    client,
    register,
    httpRequestsTotal,
    httpRequestDuration,
    httpInFlight,
    kafkaEventsProduced,
    kafkaEventsConsumed,
    kafkaEventProcessingDuration,
    metricsMiddleware,
    metricsHandler
  };
}

function normalizePath(path) {
  return path
    .replace(/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/gi, ':id')
    .replace(/\/\d+(?=\/|$)/g, '/:id');
}
