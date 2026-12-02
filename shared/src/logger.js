export function createLogger(serviceName) {
  const levelOrder = { debug: 10, info: 20, warn: 30, error: 40 };
  const configuredLevel = (process.env.LOG_LEVEL || 'info').toLowerCase();
  const threshold = levelOrder[configuredLevel] ?? 20;

  function log(level, message, meta = {}) {
    if ((levelOrder[level] ?? 20) < threshold) return;
    const entry = {
      timestamp: new Date().toISOString(),
      level,
      service: serviceName,
      message,
      ...meta
    };
    const line = JSON.stringify(entry);
    if (level === 'error') {
      process.stderr.write(`${line}\n`);
    } else {
      process.stdout.write(`${line}\n`);
    }
  }

  return {
    debug: (msg, meta) => log('debug', msg, meta),
    info: (msg, meta) => log('info', msg, meta),
    warn: (msg, meta) => log('warn', msg, meta),
    error: (msg, meta) => log('error', msg, meta)
  };
}
