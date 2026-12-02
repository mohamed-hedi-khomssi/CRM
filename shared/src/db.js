import pg from 'pg';

const { Pool } = pg;

export function createDatabase({ connectionString, logger }) {
  const mode = (process.env.STORAGE_MODE || 'postgres').toLowerCase();
  if (mode === 'memory') {
    logger.info('Database running in in-memory mode');
    return {
      mode: 'memory',
      pool: null,
      async init() {},
      async query() {
        throw new Error('SQL query called in memory mode');
      },
      async healthCheck() {
        return true;
      },
      async close() {}
    };
  }

  const pool = new Pool({
    connectionString: connectionString || process.env.DATABASE_URL,
    max: Number(process.env.DB_POOL_MAX || 10),
    idleTimeoutMillis: 30000,
    connectionTimeoutMillis: 5000
  });

  pool.on('error', (err) => {
    logger.error('Unexpected PostgreSQL pool error', { error: err.message });
  });

  return {
    mode: 'postgres',
    pool,
    async init(schemaSql) {
      let attempt = 0;
      const maxAttempts = 15;
      while (attempt < maxAttempts) {
        attempt += 1;
        try {
          await pool.query('SELECT 1');
          if (schemaSql) {
            await pool.query(schemaSql);
          }
          logger.info('PostgreSQL connection and schema initialized');
          return;
        } catch (err) {
          const delayMs = Math.min(1000 * attempt, 5000);
          logger.warn(`PostgreSQL init attempt ${attempt} failed, retrying...`, {
            error: err.message,
            delayMs
          });
          await new Promise((r) => setTimeout(r, delayMs));
        }
      }
      throw new Error('Failed to initialize PostgreSQL connection');
    },
    query: (text, params) => pool.query(text, params),
    async healthCheck() {
      try {
        await pool.query('SELECT 1');
        return true;
      } catch {
        return false;
      }
    },
    async close() {
      await pool.end();
    }
  };
}
