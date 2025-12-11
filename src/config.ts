/**
 * Global configuration (single source of truth)
 * Reads from environment variables with sensible defaults.
 */

export type StartMode = 'latest' | 'checkpoint' | 'slot' | 'date';

export type Network = 'mainnet' | 'devnet';

export type AppConfig = {
  heliusApiKey: string;
  network: Network;
  rpcUrl: string;
  apiBaseUrl: string;
  dbUrl: string;
  redisUrl: string;
  useQueue: boolean;
  pollingIntervalMs: number;
  checkpointInterval: number;
  majorTokenMints: string[];
  startMode: StartMode;
  startSlot?: number; // Used when startMode is 'slot'
  startDate?: string; // ISO date string, used when startMode is 'date'
  // Backfill feature flag (enables all backfill operations)
  enableBackfill: boolean;
  // Backfill parameters
  backfillStartDate?: string; // ISO date string, start date for backfill
  backfillEndDate?: string; // ISO date string, end date for backfill (defaults to now)
  backfillDays?: number; // Number of days to backfill (defaults to 30)
};

const DEFAULT_POLL_INTERVAL_MS = 10_000;
const DEFAULT_CHECKPOINT_INTERVAL = 100;

// Parse start mode from env: 'latest', 'checkpoint', 'slot:<number>', or 'date:<ISO-date>'
function parseStartMode(): { mode: StartMode; slot?: number; date?: string } {
  const startConfig = process.env.START_MODE || 'checkpoint';

  if (startConfig === 'latest') {
    return { mode: 'latest' };
  }

  if (startConfig === 'checkpoint') {
    return { mode: 'checkpoint' };
  }

  if (startConfig.startsWith('slot:')) {
    const slot = parseInt(startConfig.split(':')[1]);
    if (isNaN(slot)) {
      throw new Error(`Invalid START_MODE slot value: ${startConfig}`);
    }
    return { mode: 'slot', slot };
  }

  if (startConfig.startsWith('date:')) {
    const dateStr = startConfig.split(':').slice(1).join(':'); // Handle ISO dates with colons
    const date = new Date(dateStr);
    if (isNaN(date.getTime())) {
      throw new Error(`Invalid START_MODE date value: ${startConfig}`);
    }
    return { mode: 'date', date: dateStr };
  }

  // Default to checkpoint mode
  return { mode: 'checkpoint' };
}

const startConfig = parseStartMode();

// Parse backfill dates
function parseBackfillDates(): {
  startDate?: string;
  endDate?: string;
  days?: number;
} {
  const startDate = process.env.BACKFILL_START_DATE;
  const endDate = process.env.BACKFILL_END_DATE;
  const days = process.env.BACKFILL_DAYS
    ? Number(process.env.BACKFILL_DAYS)
    : undefined;

  // Validate dates if provided
  if (startDate) {
    const date = new Date(startDate);
    if (isNaN(date.getTime())) {
      throw new Error(`Invalid BACKFILL_START_DATE: ${startDate}`);
    }
  }
  if (endDate) {
    const date = new Date(endDate);
    if (isNaN(date.getTime())) {
      throw new Error(`Invalid BACKFILL_END_DATE: ${endDate}`);
    }
  }

  return { startDate, endDate, days };
}

const backfillDates = parseBackfillDates();

// Parse network configuration
const network: Network =
  (process.env.NETWORK || 'devnet').toLowerCase() === 'mainnet'
    ? 'mainnet'
    : 'devnet';

// Set RPC URLs based on network
const getRpcUrl = (net: Network): string => {
  return net === 'mainnet'
    ? 'https://mainnet.helius-rpc.com'
    : 'https://devnet.helius-rpc.com';
};

const getApiBaseUrl = (net: Network): string => {
  return net === 'mainnet'
    ? 'https://api-mainnet.helius-rpc.com/v0'
    : 'https://api-devnet.helius-rpc.com/v0';
};

// Token mints - use devnet addresses for devnet
const getTokenMints = (net: Network): string[] => {
  if (net === 'devnet') {
    // Devnet token mints (common test tokens)
    return [
      'Gh9ZwEmdLJ8DscKNTkTqPbNwLNNBjuSzaG9Vp2KGtKJr', // USDC Devnet
      '4zMMC9srt5Ri5X14GAgXhaHii3GnPAEERYPJgZJDncDU', // USDT Devnet
      'So11111111111111111111111111111111111111112', // SOL (Wrapped) - same on both
    ];
  }
  // Mainnet token mints
  return [
    'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v', // USDC
    'Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB', // USDT
    'So11111111111111111111111111111111111111112', // SOL (Wrapped)
  ];
};

export const config: AppConfig = {
  heliusApiKey: process.env.HELIUS_API_KEY || '',
  network,
  rpcUrl: getRpcUrl(network),
  apiBaseUrl: getApiBaseUrl(network),
  dbUrl:
    process.env.DATABASE_URL ||
    'postgresql://postgres:password@localhost:5432/solana_index',
  redisUrl: process.env.REDIS_URL || 'redis://localhost:6379',
  useQueue: (process.env.USE_QUEUE || 'true').toLowerCase() === 'true',
  pollingIntervalMs:
    Number(process.env.POLL_INTERVAL_MS) || DEFAULT_POLL_INTERVAL_MS,
  checkpointInterval:
    Number(process.env.CHECKPOINT_INTERVAL) || DEFAULT_CHECKPOINT_INTERVAL,
  majorTokenMints: getTokenMints(network),
  startMode: startConfig.mode,
  startSlot: startConfig.slot,
  startDate: startConfig.date,
  // Backfill feature flag (enables all backfill operations)
  // Defaults to true if not set (opt-out instead of opt-in)
  enableBackfill: process.env.ENABLE_BACKFILL
    ? process.env.ENABLE_BACKFILL.toLowerCase() === 'true'
    : true,
  // Backfill parameters
  backfillStartDate: backfillDates.startDate,
  backfillEndDate: backfillDates.endDate,
  backfillDays: backfillDates.days,
};

export function getConfig(): AppConfig {
  return config;
}
