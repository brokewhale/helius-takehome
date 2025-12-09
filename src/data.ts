import { QueryResult } from 'pg';
import { query } from './db';
import { TokenTransfer } from './types';

/**
 * Normalize timestamp to a Date object.
 * Handles:
 * - Date
 * - number (seconds or milliseconds)
 * - string (ISO or numeric)
 */
function normalizeDate(input: any): Date | null {
  if (input instanceof Date) return input;
  if (typeof input === 'number') {
    // If it's in seconds (10 digits), convert to ms
    const num = input < 1e12 ? input * 1000 : input;
    const d = new Date(num);
    return isNaN(d.getTime()) ? null : d;
  }
  if (typeof input === 'string') {
    // Try numeric string
    const num = Number(input);
    if (!Number.isNaN(num)) {
      return normalizeDate(num);
    }
    // Try ISO string
    const d = new Date(input);
    return isNaN(d.getTime()) ? null : d;
  }
  return null;
}

/**
 * Convert Date to local timezone string for PostgreSQL TIMESTAMP
 * PostgreSQL TIMESTAMP stores values as-is, so we need to convert UTC to local time
 */
function toLocalTimestamp(date: Date): string {
  // Format date in local timezone as YYYY-MM-DD HH:mm:ss.sss
  const year = date.getFullYear();
  const month = String(date.getMonth() + 1).padStart(2, '0');
  const day = String(date.getDate()).padStart(2, '0');
  const hours = String(date.getHours()).padStart(2, '0');
  const minutes = String(date.getMinutes()).padStart(2, '0');
  const seconds = String(date.getSeconds()).padStart(2, '0');
  const milliseconds = String(date.getMilliseconds()).padStart(3, '0');
  return `${year}-${month}-${day} ${hours}:${minutes}:${seconds}.${milliseconds}`;
}

/**
 * Ensure token exists in tokens table (idempotent)
 * Returns the token symbol
 */
async function ensureTokenExists(tokenMint: string, decimals: number): Promise<string> {
  // Try to insert (will be ignored if exists)
  await query(
    `INSERT INTO tokens (mint_address, symbol, name, decimals)
     VALUES ($1, $2, $3, $4)
     ON CONFLICT (mint_address) DO NOTHING`,
    [tokenMint, 'UNKNOWN', 'Unknown Token', decimals]
  );
  
  // Fetch the symbol (either newly inserted or existing)
  const result = await query(
    `SELECT symbol FROM tokens WHERE mint_address = $1`,
    [tokenMint]
  );
  
  return result.rows[0]?.symbol || 'UNKNOWN';
}

export async function insertTransfer(
  transfer: TokenTransfer
): Promise<QueryResult<any>> {
  // Normalize timestamp first
  const date = normalizeDate(transfer.timestamp);
  if (!date) {
    throw new Error('Invalid timestamp on transfer');
  }
  // Convert Date to local timezone string before storing
  const localTimestamp = toLocalTimestamp(date);
  
  // Get token symbol (use provided symbol or fetch from DB)
  let tokenSymbol = transfer.tokenSymbol;
  if (!tokenSymbol) {
    try {
      tokenSymbol = await ensureTokenExists(transfer.tokenMint, transfer.decimals);
    } catch (error) {
      // Fallback to 'UNKNOWN' if fetch fails
      tokenSymbol = 'UNKNOWN';
    }
  }
  
  return query(
    `INSERT INTO token_transfers 
     (signature, slot, timestamp, token_mint, token_symbol, from_account, to_account, amount, decimals, fee, data_source)
     VALUES ($1, $2, $3::timestamp, $4, $5, $6, $7, $8, $9, $10, $11)
     ON CONFLICT (signature) DO NOTHING`,
    [
      transfer.signature,
      transfer.slot,
      localTimestamp,
      transfer.tokenMint,
      tokenSymbol,
      transfer.fromAccount,
      transfer.toAccount,
      transfer.amount,
      transfer.decimals,
      transfer.fee || null,
      transfer.dataSource || 'streamed',
    ]
  );
}

export async function loadCheckpoint(
  service: string
): Promise<number | null> {
  const result = await query(
    `SELECT slot FROM checkpoints 
     WHERE service = $1 
     ORDER BY timestamp DESC 
     LIMIT 1`,
    [service]
  );
  return result.rows.length > 0 ? result.rows[0].slot : null;
}

export async function saveCheckpoint(
  service: string,
  slot: number
): Promise<void> {
  await query(
    `INSERT INTO checkpoints (service, slot, timestamp)
     VALUES ($1, $2, NOW())
     ON CONFLICT (service) 
     DO UPDATE SET slot = $2, timestamp = NOW()`,
    [service, slot]
  );
}

/**
 * Load backfill checkpoint (date-based)
 * Returns the last processed date for a backfill operation
 */
export async function loadBackfillCheckpoint(
  service: string,
  identifier: string // e.g., token mint or account address
): Promise<Date | null> {
  const checkpointKey = `${service}:${identifier}`;
  const result = await query(
    `SELECT timestamp FROM checkpoints 
     WHERE service = $1 
     ORDER BY timestamp DESC 
     LIMIT 1`,
    [checkpointKey]
  );
  
  if (result.rows.length > 0) {
    return result.rows[0].timestamp;
  }
  return null;
}

/**
 * Save backfill checkpoint (date-based)
 * Stores the last processed date for a backfill operation
 */
export async function saveBackfillCheckpoint(
  service: string,
  identifier: string, // e.g., token mint or account address
  lastProcessedDate: Date
): Promise<void> {
  const checkpointKey = `${service}:${identifier}`;
  // Use slot field to store a timestamp representation (for compatibility)
  // Store as milliseconds since epoch
  const slot = Math.floor(lastProcessedDate.getTime() / 1000);
  
  await query(
    `INSERT INTO checkpoints (service, slot, timestamp)
     VALUES ($1, $2, $3)
     ON CONFLICT (service) 
     DO UPDATE SET slot = $2, timestamp = $3`,
    [checkpointKey, slot, lastProcessedDate]
  );
}

