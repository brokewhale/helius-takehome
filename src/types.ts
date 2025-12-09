/**
 * Type definitions for the Solana Token Transfer Indexer
 */

/**
 * Configuration interface for the token transfer indexer
 */
export interface IndexerConfig {
  heliusApiKey: string;
  dbUrl: string;
  majorTokenMints: string[];
  checkpointInterval: number; // Save checkpoint every N events
  useQueue?: boolean; // Use message queue instead of direct DB writes
  redisUrl?: string; // Redis connection URL for queue
  pollingIntervalMs?: number;
}

/**
 * Token transfer data structure
 */
export interface TokenTransfer {
  signature: string;
  slot: number;
  timestamp: Date;
  tokenMint: string;
  tokenSymbol?: string; // Token symbol (e.g., 'USDC', 'USDT', 'SOL')
  fromAccount: string;
  toAccount: string;
  amount: string; // Using string to handle large numbers
  decimals: number;
  fee?: number;
  dataSource?: 'streamed' | 'backfilled'; // Track where data came from
}

/**
 * Checkpoint data for recovery
 */
export interface Checkpoint {
  service: string;
  slot: number;
  timestamp: Date;
}

