/**
 * Global configuration (single source of truth)
 * Reads from environment variables with sensible defaults.
 */

export type StartMode = 'latest' | 'checkpoint' | 'slot' | 'date';

export type AppConfig = {
  heliusApiKey: string;
  dbUrl: string;
  redisUrl: string;
  useQueue: boolean;
  pollingIntervalMs: number;
  checkpointInterval: number;
  majorTokenMints: string[];
  startMode: StartMode;
  startSlot?: number; // Used when startMode is 'slot'
  startDate?: string; // ISO date string, used when startMode is 'date'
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

export const config: AppConfig = {
  heliusApiKey: process.env.HELIUS_API_KEY || '',
  dbUrl:
    process.env.DATABASE_URL ||
    'postgresql://postgres:password@localhost:5432/solana_index',
  redisUrl: process.env.REDIS_URL || 'redis://localhost:6379',
  useQueue: (process.env.USE_QUEUE || 'true').toLowerCase() === 'true',
  pollingIntervalMs: Number(process.env.POLL_INTERVAL_MS) || DEFAULT_POLL_INTERVAL_MS,
  checkpointInterval:
    Number(process.env.CHECKPOINT_INTERVAL) || DEFAULT_CHECKPOINT_INTERVAL,
  majorTokenMints: [
    'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v', // USDC
    'Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB', // USDT
    'So11111111111111111111111111111111111111112', // SOL (Wrapped)
  ],
  startMode: startConfig.mode,
  startSlot: startConfig.slot,
  startDate: startConfig.date,
};

export function getConfig(): AppConfig {
  return config;
}

