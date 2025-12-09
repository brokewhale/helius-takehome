/**
 * Shared utility functions
 */

import axios, { AxiosError } from 'axios';

/**
 * Parse timestamp from transaction (handles multiple formats)
 */
export function parseTimestamp(tx: any): number | null {
  const timestamp = tx.timestamp || tx.blockTime || tx.block_time;
  if (!timestamp) return null;

  const num = typeof timestamp === 'number' ? timestamp : parseInt(timestamp);
  return isNaN(num) || num <= 0 ? null : num;
}

/**
 * Create date range (days ago to now)
 */
export function createDateRange(days: number): { start: Date; end: Date } {
  const end = new Date();
  const start = new Date();
  start.setDate(start.getDate() - days);
  return { start, end };
}

/**
 * Filter transactions by date range
 */
export function filterByDate(
  transactions: any[],
  startDate: Date,
  endDate: Date
): any[] {
  return transactions.filter((tx) => {
    const timestamp = parseTimestamp(tx);
    if (!timestamp) return false;
    const txDate = new Date(timestamp * 1000);
    return txDate >= startDate && txDate <= endDate;
  });
}

/**
 * Check if error is permanent (should not retry)
 */
export function isPermanentError(error: any): boolean {
  if (axios.isAxiosError(error)) {
    const status = error.response?.status;
    if (status === 403 || status === 401) return true;
  }
  const message = error.message || '';
  return (
    message.includes('not available') ||
    message.includes('requires Developer plan')
  );
}

/**
 * Check if error is rate limit
 */
export function isRateLimit(error: any): boolean {
  return axios.isAxiosError(error) && error.response?.status === 429;
}

/**
 * Handle rate limit with backoff
 */
export async function handleRateLimit(
  delay: (ms: number) => Promise<void>
): Promise<void> {
  console.log('  ⏳ Rate limited, waiting 5 seconds...');
  await delay(5000);
}

/**
 * Extract transfer amount from transfer object
 */
export function extractAmount(transfer: any): string {
  return (
    transfer.tokenAmount?.toString() ||
    transfer.amount?.toString() ||
    '0'
  );
}

/**
 * Extract decimals from transfer object
 */
export function extractDecimals(transfer: any): number {
  return transfer.tokenAmount?.decimals || transfer.decimals || 0;
}

/**
 * Extract account addresses from transfer
 */
export function extractAccounts(transfer: any): {
  from: string;
  to: string;
} {
  return {
    from: transfer.fromUserAccount || transfer.from || '',
    to: transfer.toUserAccount || transfer.to || '',
  };
}

/**
 * Create delay promise
 */
export function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * Update pagination cursor and check if we've reached start date
 */
export function updatePagination(
  transactions: any[],
  startDate: Date
): { before: string | undefined; shouldStop: boolean } {
  if (transactions.length === 0) {
    return { before: undefined, shouldStop: true };
  }

  const lastTx = transactions[transactions.length - 1];
  const before = lastTx.signature;

  const timestamp = parseTimestamp(lastTx);
  if (timestamp) {
    const txDate = new Date(timestamp * 1000);
    if (txDate < startDate) {
      return { before, shouldStop: true };
    }
  }

  return { before, shouldStop: false };
}

/**
 * Calculate exponential backoff delay
 */
export function getBackoffDelay(retryCount: number, maxMs: number = 5000): number {
  return Math.min(1000 * Math.pow(2, retryCount - 1), maxMs);
}

/**
 * Handle API errors consistently
 */
export function handleApiError(error: any, context: string): void {
  if (isRateLimit(error)) {
    console.log(`  ⏳ Rate limited in ${context}, waiting...`);
    return;
  }
  if (isPermanentError(error)) {
    console.error(`  ❌ Permanent error in ${context}:`, error.message);
    return;
  }
  console.error(`  ❌ Error in ${context}:`, error.message);
}

