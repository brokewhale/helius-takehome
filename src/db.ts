import { Pool, PoolClient, QueryResult, QueryResultRow } from 'pg';
import { config } from './config';
import logger from './logger';

/**
 * Get local timezone (e.g., 'Africa/Lagos' for WAT)
 */
function getLocalTimezone(): string {
  try {
    return Intl.DateTimeFormat().resolvedOptions().timeZone;
  } catch {
    return 'UTC';
  }
}

/**
 * PostgreSQL pool (singleton)
 * Sets timezone to local timezone so timestamps are stored/displayed in local time
 */
const pool = new Pool({
  connectionString: config.dbUrl,
  max: 10,
  idleTimeoutMillis: 30_000,
});

// Set timezone on each new connection
pool.on('connect', async (client) => {
  try {
    const localTimezone = getLocalTimezone();
    await client.query(`SET timezone = '${localTimezone}'`);
    logger.debug({ timezone: localTimezone }, 'Database connection timezone set');
  } catch (error) {
    logger.warn({ err: error }, 'Failed to set connection timezone');
  }
});

pool.on('error', (err) => {
  logger.error({ err }, 'Unexpected PG pool error');
});

export async function query<T extends QueryResultRow = any>(
  text: string,
  params?: any[]
): Promise<QueryResult<T>> {
  return pool.query<T>(text, params);
}

export async function withClient<T>(
  fn: (client: PoolClient) => Promise<T>
): Promise<T> {
  const client = await pool.connect();
  try {
    return await fn(client);
  } finally {
    client.release();
  }
}

export { pool as dbPool };

