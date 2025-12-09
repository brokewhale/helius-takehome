/**
 * Recovery Service
 *
 * Recovers missing data after failures by identifying gaps
 * and fetching missing transactions from Helius.
 */

import axios from 'axios';
import { TokenTransfer } from '../types';
import {
  parseTimestamp,
  filterByDate,
  extractAmount,
  extractDecimals,
  extractAccounts,
  delay,
  isRateLimit,
  handleRateLimit,
} from '../utils';
import { insertTransfer, loadCheckpoint } from '../data';
import { query } from '../db';
import logger from '../logger';
import { config } from '../config';

const BASE_URL = config.apiBaseUrl;
const RPC_URL = config.rpcUrl;

/**
 * Recover missing data between last checkpoint and current time
 */
export async function recoverFromFailure(): Promise<void> {
  try {
    const checkpoint = await getLastCheckpoint();
    if (!checkpoint) {
      logger.warn('No checkpoint found, cannot recover');
      return;
    }

    logger.info(
      {
        slot: checkpoint.slot,
        timestamp: checkpoint.timestamp.toISOString(),
      },
      'Recovering from checkpoint'
    );

    const currentSlot = await getCurrentSlot();
    logger.info({ currentSlot }, 'Current slot');

    if (checkpoint.slot >= currentSlot) {
      logger.info('No recovery needed, already up to date');
      return;
    }

    const gapSlots = currentSlot - checkpoint.slot;
    logger.info({ gapSlots }, 'Gap detected');

    // Calculate time range for recovery (from checkpoint time to now)
    const startDate = checkpoint.timestamp;
    const endDate = new Date();

    logger.info({ startDate, endDate }, 'Recovering transactions');

    if (config.majorTokenMints.length === 0) {
      logger.warn('No token mints configured, skipping recovery');
      return;
    }

    let totalRecovered = 0;
    for (const tokenMint of config.majorTokenMints) {
      logger.info(
        { tokenMint: tokenMint.substring(0, 8) },
        'Recovering transfers'
      );
      const count = await recoverTokenTransfers(tokenMint, startDate, endDate);
      totalRecovered += count;
      await delay(1000); // Rate limiting
    }

    logger.info({ totalRecovered }, 'Recovery completed');
  } catch (error) {
    logger.error({ err: error }, 'Recovery failed');
    throw error;
  }
}

/**
 * Recover token transfers for a specific mint in the time range
 */
async function recoverTokenTransfers(
  tokenMint: string,
  startDate: Date,
  endDate: Date
): Promise<number> {
  let before: string | undefined = undefined;
  let totalTransfers = 0;
  let hasMore = true;
  let page = 0;
  const maxPages = 50; // Limit recovery to prevent excessive API calls

  while (hasMore && page < maxPages) {
    try {
      const transactions = await fetchTransactions(tokenMint, before);

      if (transactions.length === 0) {
        hasMore = false;
        break;
      }

      // Filter by date range
      const filtered = filterByDate(transactions, startDate, endDate);

      if (filtered.length === 0 && transactions.length > 0) {
        // Check if we've gone past the start date
        const lastTx = transactions[transactions.length - 1];
        const timestamp = parseTimestamp(lastTx);
        if (timestamp) {
          const txDate = new Date(timestamp * 1000);
          if (txDate < startDate) {
            hasMore = false;
            break;
          }
        }
      }

      // Process transactions
      const transfers = await processTransactions(filtered, tokenMint);
      totalTransfers += transfers;

      if (transactions.length > 0) {
        before = transactions[transactions.length - 1].signature;
      } else {
        hasMore = false;
      }

      page++;
      await delay(200);
    } catch (error: any) {
      if (isRateLimit(error)) {
        await handleRateLimit(delay);
        continue;
      }
      logger.error({ err: error, tokenMint }, 'Error recovering');
      hasMore = false;
    }
  }

  return totalTransfers;
}

/**
 * Process transactions and extract token transfers
 */
async function processTransactions(
  transactions: any[],
  filterMint: string
): Promise<number> {
  let count = 0;

  for (const tx of transactions) {
    if (!tx.tokenTransfers || tx.tokenTransfers.length === 0) {
      continue;
    }

    for (const transfer of tx.tokenTransfers) {
      if (transfer.mint !== filterMint) continue;
      if (!config.majorTokenMints.includes(transfer.mint)) continue;

      await storeTransfer(tx, transfer);
      count++;
    }
  }

  return count;
}

/**
 * Store token transfer
 */
async function storeTransfer(transaction: any, transfer: any): Promise<void> {
  try {
    const timestamp = parseTimestamp(transaction);
    if (!timestamp) return;

    const accounts = extractAccounts(transfer);
    const transferData: TokenTransfer = {
      signature: transaction.signature,
      slot: transaction.slot || 0,
      timestamp: new Date(timestamp * 1000),
      tokenMint: transfer.mint,
      fromAccount: accounts.from,
      toAccount: accounts.to,
      amount: extractAmount(transfer),
      decimals: extractDecimals(transfer),
      fee: transaction.fee || undefined,
      dataSource: 'streamed', // Mark as recovered/streamed
    };

    await insertTransfer(transferData);
  } catch (error) {
    // Silently ignore - likely duplicate
  }
}

/**
 * Fetch transactions from Helius API
 */
async function fetchTransactions(
  address: string,
  before?: string
): Promise<any[]> {
  const url = `${BASE_URL}/addresses/${address}/transactions`;
  const params: any = {
    'api-key': config.heliusApiKey,
    type: 'TRANSFER',
  };

  if (before) {
    params.before = before;
  }

  try {
    const response = await axios.get(url, { params, timeout: 30000 }); // 30 seconds timeout
    return response.data || [];
  } catch (error) {
    if (axios.isAxiosError(error)) {
      const errorData = error.response?.data;
      const errorMessage =
        errorData?.error?.message ||
        errorData?.message ||
        error.response?.statusText;
      throw new Error(
        `API error: ${error.response?.status} - ${
          errorMessage || error.response?.statusText
        }`
      );
    }
    throw error;
  }
}

/**
 * Get last checkpoint from database
 */
async function getLastCheckpoint(): Promise<{
  slot: number;
  timestamp: Date;
} | null> {
  const result = await query(
    `SELECT slot, timestamp FROM checkpoints 
     WHERE service = $1 
     ORDER BY timestamp DESC 
     LIMIT 1`,
    ['transfer_indexer']
  );

  if (result.rows.length === 0) {
    return null;
  }

  return {
    slot: result.rows[0].slot,
    timestamp: result.rows[0].timestamp,
  };
}

/**
 * Get current slot from Helius RPC
 */
async function getCurrentSlot(): Promise<number> {
  try {
    const response = await axios.post(
      `${RPC_URL}/?api-key=${config.heliusApiKey}`,
      {
        jsonrpc: '2.0',
        id: 1,
        method: 'getSlot',
      },
      {
        timeout: 10000,
      }
    );

    if (response.data.error) {
      throw new Error(`RPC error: ${response.data.error.message}`);
    }

    return response.data.result;
  } catch (error) {
    logger.error({ err: error }, 'Failed to get current slot');
    throw error;
  }
}
