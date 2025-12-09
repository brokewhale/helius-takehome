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
 * Convert Date to Unix timestamp (seconds)
 */
export function dateToUnixTimestamp(date: Date): number {
  return Math.floor(date.getTime() / 1000);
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

/**
 * Estimate slot number from date using average block time
 * Solana has ~400ms per slot on average
 */
export function estimateSlotFromDate(
  targetDate: Date,
  currentSlot: number,
  currentTime: Date = new Date()
): number {
  const timeDiffMs = currentTime.getTime() - targetDate.getTime();
  const slotsDiff = Math.floor(timeDiffMs / 400); // ~400ms per slot
  return Math.max(0, currentSlot - slotsDiff);
}

/**
 * Get slot number for a given date using getBlockTime RPC
 * Uses binary search approach for efficiency
 * Note: This function is kept for potential future use but not currently used
 */
export async function getSlotFromDate(
  targetDate: Date,
  rpcUrl: string,
  apiKey: string,
  currentSlot?: number
): Promise<number | null> {
  try {
    // First, get current slot if not provided
    if (!currentSlot) {
      const slotResponse = await axios.post(
        `${rpcUrl}/?api-key=${apiKey}`,
        {
          jsonrpc: '2.0',
          id: 1,
          method: 'getSlot',
        },
        { timeout: 10000 }
      );
      if (slotResponse.data.error) {
        throw new Error(`RPC error: ${slotResponse.data.error.message}`);
      }
      currentSlot = slotResponse.data.result;
    }

    // Estimate slot first
    const estimatedSlot = estimateSlotFromDate(targetDate, currentSlot!);
    
    // Binary search around estimated slot
    let low = Math.max(0, estimatedSlot - 100000); // Search within 100k slots
    let high = Math.min(currentSlot!, estimatedSlot + 100000);
    let bestSlot = estimatedSlot;
    let bestDiff = Infinity;

    // Try to find exact match within reasonable range
    for (let i = 0; i < 20; i++) {
      const testSlot = Math.floor((low + high) / 2);
      
      try {
        const blockResponse = await axios.post(
          `${rpcUrl}/?api-key=${apiKey}`,
          {
            jsonrpc: '2.0',
            id: 1,
            method: 'getBlockTime',
            params: [testSlot],
          },
          { timeout: 10000 }
        );

        if (blockResponse.data.error) {
          // Slot might not exist, adjust search
          if (blockResponse.data.error.code === -32004) {
            // Slot not found, try lower
            high = testSlot - 1;
            continue;
          }
          throw new Error(`RPC error: ${blockResponse.data.error.message}`);
        }

        const blockTime = blockResponse.data.result;
        if (!blockTime) {
          high = testSlot - 1;
          continue;
        }

        const blockDate = new Date(blockTime * 1000);
        const diff = Math.abs(blockDate.getTime() - targetDate.getTime());

        if (diff < bestDiff) {
          bestDiff = diff;
          bestSlot = testSlot;
        }

        if (blockDate < targetDate) {
          low = testSlot + 1;
        } else {
          high = testSlot - 1;
        }

        // If we're within 1 hour, that's good enough
        if (diff < 3600000) {
          break;
        }
      } catch (error: any) {
        // If error, try estimation fallback
        if (i === 0) {
          return estimatedSlot;
        }
        break;
      }

      await delay(50); // Small delay to avoid rate limits
    }

    return bestSlot;
  } catch (error: any) {
    // Fallback to estimation
    if (currentSlot !== undefined) {
      return estimateSlotFromDate(targetDate, currentSlot);
    }
    return null;
  }
}

/**
 * Convert date range to slot range
 */
export async function getSlotRangeFromDateRange(
  startDate: Date,
  endDate: Date,
  rpcUrl: string,
  apiKey: string
): Promise<{ startSlot: number; endSlot: number } | null> {
  try {
    // Get current slot first
    const slotResponse = await axios.post(
      `${rpcUrl}/?api-key=${apiKey}`,
      {
        jsonrpc: '2.0',
        id: 1,
        method: 'getSlot',
      },
      { timeout: 10000 }
    );

    if (slotResponse.data.error) {
      throw new Error(`RPC error: ${slotResponse.data.error.message}`);
    }

    const currentSlot = slotResponse.data.result;
    const currentTime = new Date();

    // Get start slot
    const startSlot = await getSlotFromDate(startDate, rpcUrl, apiKey, currentSlot);
    if (!startSlot) {
      // Fallback to estimation
      const estimated = estimateSlotFromDate(startDate, currentSlot, currentTime);
      return { startSlot: estimated, endSlot: currentSlot };
    }

    // Get end slot (usually current slot, but could be in the past)
    const endSlot = endDate >= currentTime 
      ? currentSlot 
      : (await getSlotFromDate(endDate, rpcUrl, apiKey, currentSlot)) || currentSlot;

    return { startSlot, endSlot };
  } catch (error) {
    // Fallback to estimation
    try {
      const slotResponse = await axios.post(
        `${rpcUrl}/?api-key=${apiKey}`,
        {
          jsonrpc: '2.0',
          id: 1,
          method: 'getSlot',
        },
        { timeout: 10000 }
      );
      if (!slotResponse.data.error) {
        const currentSlot = slotResponse.data.result;
        const currentTime = new Date();
        return {
          startSlot: estimateSlotFromDate(startDate, currentSlot, currentTime),
          endSlot: endDate >= currentTime 
            ? currentSlot 
            : estimateSlotFromDate(endDate, currentSlot, currentTime),
        };
      }
    } catch {
      // Ignore fallback errors
    }
    return null;
  }
}

