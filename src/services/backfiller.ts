/**
 * Historical Data Backfiller (functional)
 *
 * Handles backfilling the last 30 days of token transfer data
 * using Helius Enhanced Transactions API.
 *
 * Supports two approaches:
 * 1. Account-specific backfilling (--backfill-account)
 * 2. Mint-centric approach (default) - fetches token accounts for each mint
 */

import axios, { AxiosError } from 'axios';
import { TokenTransfer } from '../types';
import {
  parseTimestamp,
  createDateRange,
  filterByDate,
  isPermanentError,
  isRateLimit,
  handleRateLimit,
  extractAmount,
  extractDecimals,
  extractAccounts,
  delay,
  updatePagination,
  getBackoffDelay,
} from '../utils';
import { insertTransfer, loadBackfillCheckpoint, saveBackfillCheckpoint } from '../data';
import logger from '../logger';
import { config } from '../config';

const BASE_URL = 'https://api-mainnet.helius-rpc.com/v0';
const RPC_URL = 'https://mainnet.helius-rpc.com';
const BACKFILL_SERVICE = 'backfiller';

// Module-level state
let useGetTransactionsForAddress = false;

/**
 * Initialize backfiller
 */
export async function initialize(): Promise<void> {
  logger.info('✅ Backfiller ready (using pooled DB connections)');
  
  if (!config.enableBackfill) {
    logger.warn('⚠️  Backfill is disabled via ENABLE_BACKFILL feature flag');
  }
}

/**
 * Get backfill date range from config or defaults
 */
function getBackfillDateRange(): { start: Date; end: Date } {
  let startDate: Date;
  let endDate: Date;

  if (config.backfillStartDate) {
    startDate = new Date(config.backfillStartDate);
  } else if (config.backfillDays) {
    const range = createDateRange(config.backfillDays);
    startDate = range.start;
  } else {
    // Default to 30 days
    const range = createDateRange(30);
    startDate = range.start;
  }

  if (config.backfillEndDate) {
    endDate = new Date(config.backfillEndDate);
  } else {
    endDate = new Date(); // Now
  }

  return { start: startDate, end: endDate };
}

/**
 * Main backfill function - Mint-centric approach
 * Uses config parameters and supports recovery from checkpoints
 */
export async function backfillLast30Days(): Promise<void> {
  if (!config.enableBackfill) {
    logger.warn('⚠️  Backfill is disabled via ENABLE_BACKFILL feature flag');
    return;
  }

  const { start: startDate, end: endDate } = getBackfillDateRange();

  logger.info({ startDate, endDate }, '📅 Backfilling');
  logger.info('🔄 Using mint-centric approach:\n');

  for (const tokenMint of config.majorTokenMints) {
    try {
      logger.info({ tokenMint: tokenMint.substring(0, 8) }, '🪙 Processing token mint');
      
      // Check for existing checkpoint (recovery)
      const checkpointDate = await loadBackfillCheckpoint(BACKFILL_SERVICE, tokenMint);
      let actualStartDate = startDate;
      
      if (checkpointDate) {
        if (checkpointDate >= endDate) {
          logger.info({ 
            checkpointDate, 
            endDate 
          }, '📌 Checkpoint is at or past end date, skipping this token mint');
          continue; // Skip this token mint, already completed
        }
        if (checkpointDate > startDate && checkpointDate < endDate) {
          logger.info({ 
            checkpointDate, 
            originalStartDate: startDate 
          }, '📌 Found checkpoint, resuming from checkpoint date');
          actualStartDate = checkpointDate;
        }
      }
      
      await backfillTokenMintCentric(tokenMint, actualStartDate, endDate);
      
      // Save checkpoint after successful completion
      await saveBackfillCheckpoint(BACKFILL_SERVICE, tokenMint, endDate);
      
      await delay(1000);
    } catch (error) {
      logger.error({ err: error, tokenMint }, '❌ Error backfilling token mint, continuing to next');
      // Continue with next token mint even if one fails
    }
  }

  logger.info('✅ Backfill completed!');
}

/**
 * Backfill for a specific account address
 * Uses config parameters and supports recovery from checkpoints
 */
export async function backfillAccount(
  accountAddress: string,
  days?: number
): Promise<void> {
  if (!config.enableBackfill) {
    logger.warn('⚠️  Backfill is disabled via ENABLE_BACKFILL feature flag');
    return;
  }

  // Use config days if not provided
  const backfillDays = days || config.backfillDays || 30;
  const { start: startDate, end: endDate } = createDateRange(backfillDays);

  logger.info({ accountAddress, startDate, endDate }, '📅 Backfilling account');

  // Check for existing checkpoint (recovery)
  const checkpointDate = await loadBackfillCheckpoint(BACKFILL_SERVICE, accountAddress);
  let actualStartDate = startDate;
  
  if (checkpointDate) {
    if (checkpointDate >= endDate) {
      logger.info({ 
        checkpointDate, 
        endDate 
      }, '📌 Checkpoint is at or past end date, backfill already completed');
      return; // Already completed
    }
    if (checkpointDate > startDate && checkpointDate < endDate) {
      logger.info({ 
        checkpointDate, 
        originalStartDate: startDate 
      }, '📌 Found checkpoint, resuming from checkpoint date');
      actualStartDate = checkpointDate;
    }
  }

  try {
    const totalTransfers = await backfillAccountTransactions(
      accountAddress,
      actualStartDate,
      endDate
    );

    // Save checkpoint after successful completion
    await saveBackfillCheckpoint(BACKFILL_SERVICE, accountAddress, endDate);

    logger.info({ totalTransfers }, '✅ Backfill completed');
  } catch (error) {
    logger.error({ err: error, accountAddress }, '❌ Error backfilling account');
    throw error;
  }
}

/**
 * Mint-centric approach: Backfill transfers for a specific token mint
 */
async function backfillTokenMintCentric(
  tokenMint: string,
  startDate: Date,
  endDate: Date
): Promise<void> {
  logger.info({ tokenMint: tokenMint.substring(0, 8) }, '📋 Attempting to fetch token accounts');

  // Step 1: Try to get token accounts for this mint
  const tokenAccounts = await getTokenAccountsForMint(tokenMint);

  // If we got token accounts, use account-centric approach
  if (tokenAccounts.length > 0) {
    logger.info({ count: tokenAccounts.length }, '✅ Found token accounts');
    const topAccounts = tokenAccounts.slice(0, 100); // Process top 100 accounts
    logger.info({ count: topAccounts.length }, '📊 Processing top accounts\n');

    let totalTransfers = 0;
    for (let i = 0; i < topAccounts.length; i++) {
      const account = topAccounts[i];
      logger.info({ 
        index: i + 1, 
        total: topAccounts.length,
        account: account.substring(0, 8) 
      }, '📁 Processing account');

      try {
        const transfers = await backfillAccountTransactions(
          account,
          startDate,
          endDate,
          tokenMint
        );
        totalTransfers += transfers;
        
        // Save checkpoint after each account (for recovery)
        await saveBackfillCheckpoint(BACKFILL_SERVICE, tokenMint, endDate);
        
        await delay(200); // Rate limiting
      } catch (error: any) {
        logger.error({ err: error, account }, '❌ Error processing account');
        // Save checkpoint even on error to resume from this point
        await saveBackfillCheckpoint(BACKFILL_SERVICE, tokenMint, endDate).catch(() => {});
        continue;
      }
    }

    logger.info({ totalTransfers }, '✅ Completed');
    return;
  }

  // Fallback: Query mint address directly
  logger.warn('⚠️  Too many token accounts for this mint (or fetch failed)');
  logger.info('🔄 Falling back to querying mint address directly...');
  await backfillTokenDirect(tokenMint, startDate, endDate);
}

/**
 * Direct mint backfill: Query mint address for transactions
 */
async function backfillTokenDirect(
  tokenMint: string,
  startDate: Date,
  endDate: Date
): Promise<void> {
  let before: string | undefined = undefined;
  let totalTransfers = 0;
  let hasMore = true;
  let page = 0;

  while (hasMore && page < 100) {
    try {
      const transactions = await fetchTransactions(tokenMint, before);

      if (transactions.length === 0) {
        hasMore = false;
        break;
      }

      // Filter transactions by date range
      const filteredTransactions = filterByDate(
        transactions,
        startDate,
        endDate
      );

      logger.info({ 
        page: page + 1, 
        total: transactions.length, 
        filtered: filteredTransactions.length 
      }, '📄 Page');

      // Process each transaction (filter by specific mint)
      const transfers = await processTransactions(
        filteredTransactions,
        tokenMint
      );
      totalTransfers += transfers;

      // Save checkpoint after each page (for recovery)
      const latestDate = filteredTransactions.length > 0 
        ? new Date(Math.max(...filteredTransactions.map(t => t.timestamp * 1000)))
        : endDate;
      await saveBackfillCheckpoint(BACKFILL_SERVICE, tokenMint, latestDate).catch(() => {});

      // Update pagination cursor
      const { before: newBefore, shouldStop } = updatePagination(
        transactions,
        startDate
      );
      before = newBefore;

      if (shouldStop) {
        if (newBefore) {
          logger.info({ startDate }, '✅ Reached start date, stopping backfill');
        }
        hasMore = false;
        break;
      }

      await delay(200);
      page++;
    } catch (error) {
      if (isRateLimit(error)) {
        await handleRateLimit(delay);
        continue;
      }
      logger.error({ err: error }, '❌ Error fetching transactions');
      hasMore = false;
    }
  }

  logger.info({ totalTransfers }, '✅ Completed (direct query)');
}

/**
 * Get token accounts for a specific mint
 */
async function getTokenAccountsForMint(mint: string): Promise<string[]> {
  try {
    const response = await axios.post(
      `${RPC_URL}/?api-key=${config.heliusApiKey}`,
      {
        jsonrpc: '2.0',
        id: 1,
        method: 'getProgramAccounts',
        params: [
          'TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA', // Token Program ID
          {
            filters: [
              {
                dataSize: 165, // Token account data size
              },
              {
                memcmp: {
                  offset: 0, // Mint address is at offset 0 in token account
                  bytes: mint,
                },
              },
            ],
            encoding: 'base58',
          },
        ],
      },
      { timeout: 30000 }
    );

    if (response.data.error) {
      throw new Error(`RPC error: ${response.data.error.message}`);
    }

    // Extract account addresses (pubkey)
    const accounts = (response.data.result || []).map(
      (acc: any) => acc.pubkey
    );
    return accounts;
  } catch (error: any) {
    logger.error({ err: error }, '❌ Error fetching token accounts');
    logger.info('💡 Falling back to alternative method...');
    return [];
  }
}

/**
 * Backfill transactions for a specific account
 */
async function backfillAccountTransactions(
  accountAddress: string,
  startDate: Date,
  endDate: Date,
  filterMint?: string
): Promise<number> {
  // Try getTransactionsForAddress first (with retries)
  const maxRetries = 3;
  let retryCount = 0;

  while (retryCount < maxRetries) {
    try {
      return await backfillAccountWithGetTransactionsForAddress(
        accountAddress,
        startDate,
        endDate,
        filterMint
      );
    } catch (error: any) {
      retryCount++;

      if (isPermanentError(error) || retryCount >= maxRetries) {
        logger.warn({ retries: retryCount }, '⚠️  getTransactionsForAddress not available');
        logger.info('🔄 Falling back to Enhanced Transactions API');
        break;
      }

      // Temporary error - retry with exponential backoff
      const backoffMs = getBackoffDelay(retryCount);
      logger.warn({ 
        attempt: retryCount, 
        maxRetries, 
        error: error.message,
        backoffMs 
      }, '⚠️  Error, retrying');
      await delay(backoffMs);
    }
  }

  // Fall back to Enhanced Transactions API
  return await backfillAccountWithEnhancedAPI(
    accountAddress,
    startDate,
    endDate,
    filterMint
  );
}

/**
 * Backfill using getTransactionsForAddress RPC method (requires paid plan)
 */
async function backfillAccountWithGetTransactionsForAddress(
  accountAddress: string,
  startDate: Date,
  endDate: Date,
  filterMint?: string
): Promise<number> {
  let paginationToken: string | undefined = undefined;
  let totalTransfers = 0;
  let hasMore = true;
  let page = 0;

  if (!useGetTransactionsForAddress) {
    logger.info('🔷 Trying getTransactionsForAddress RPC (paid plan feature)...');
    useGetTransactionsForAddress = true;
  }

  while (hasMore && page < 100) {
    try {
      const params: any = {
        transactionDetails: 'full',
        sortOrder: 'desc',
        limit: 100,
        filters: {
          blockTime: {
            gte: Math.floor(startDate.getTime() / 1000),
            lte: Math.floor(endDate.getTime() / 1000),
          },
          status: 'succeeded',
        },
        encoding: 'jsonParsed',
        maxSupportedTransactionVersion: 0,
      };

      if (paginationToken) {
        params.paginationToken = paginationToken;
      }

      const response = await axios.post(
        `${RPC_URL}/?api-key=${config.heliusApiKey}`,
        {
          jsonrpc: '2.0',
          id: 1,
          method: 'getTransactionsForAddress',
          params: [accountAddress, params],
        },
        { timeout: 30000 }
      );

      if (response.data.error) {
        if (response.data.error.code === -32601) {
          throw new Error(
            'getTransactionsForAddress not available - requires Developer plan or higher'
          );
        }
        throw new Error(`RPC error: ${response.data.error.message}`);
      }

      const result = response.data.result;
      const transactions = result.data || [];
      paginationToken = result.paginationToken;

      if (transactions.length === 0) {
        hasMore = false;
        break;
      }

      logger.info({ count: transactions.length }, '📄 Got transactions');

      // Process transactions
      const transfers = await processTransactions(
        transactions,
        filterMint
      );
      totalTransfers += transfers;

      // Save checkpoint after each page (for recovery)
      if (transactions.length > 0) {
        const latestTimestamp = Math.max(...transactions.map((t: any) => t.blockTime || t.timestamp || 0));
        const latestDate = new Date(latestTimestamp * 1000);
        const checkpointId = filterMint || accountAddress;
        await saveBackfillCheckpoint(BACKFILL_SERVICE, checkpointId, latestDate).catch(() => {});
      }

      // Check if we have more pages
      if (!paginationToken) {
        hasMore = false;
      }

      page++;
      await delay(200); // Rate limiting
    } catch (error: any) {
      if (isRateLimit(error)) {
        await handleRateLimit(delay);
        continue;
      }
      if (isPermanentError(error)) {
        throw error; // Re-throw to trigger fallback
      }
      logger.error({ err: error }, '❌ Error');
      hasMore = false;
    }
  }

  return totalTransfers;
}

/**
 * Backfill using Enhanced Transactions API (free plan compatible)
 */
async function backfillAccountWithEnhancedAPI(
  accountAddress: string,
  startDate: Date,
  endDate: Date,
  filterMint?: string
): Promise<number> {
  let before: string | undefined = undefined;
  let totalTransfers = 0;
  let hasMore = true;
  let page = 0;

  logger.info('🔷 Using Enhanced Transactions API (free plan compatible)');

  while (hasMore && page < 100) {
    try {
      const transactions = await fetchTransactions(
        accountAddress,
        before
      );

      if (transactions.length === 0) {
        hasMore = false;
        break;
      }

      logger.info({ count: transactions.length }, '📄 Got transactions');

      // Filter transactions by date range
      const filteredTransactions = filterByDate(
        transactions,
        startDate,
        endDate
      );

      logger.info({ 
        filtered: filteredTransactions.length, 
        total: transactions.length 
      }, '✅ Filtered');

      // Extract tokenTransfers and filter by mint
      const transfers = await processTransactions(
        filteredTransactions,
        filterMint
      );
      totalTransfers += transfers;

      // Save checkpoint after each page (for recovery)
      if (filteredTransactions.length > 0) {
        const latestTimestamp = Math.max(...filteredTransactions.map((t: any) => t.timestamp || 0));
        const latestDate = new Date(latestTimestamp * 1000);
        const checkpointId = filterMint || accountAddress;
        await saveBackfillCheckpoint(BACKFILL_SERVICE, checkpointId, latestDate).catch(() => {});
      }

      // Update pagination cursor
      const { before: newBefore, shouldStop } = updatePagination(
        transactions,
        startDate
      );
      before = newBefore;

      if (shouldStop) {
        if (newBefore) {
          logger.info({ startDate }, '✅ Reached start date, stopping backfill');
        }
        hasMore = false;
        break;
      }

      page++;
      await delay(200); // Rate limiting
    } catch (error: any) {
      if (isRateLimit(error)) {
        await handleRateLimit(delay);
        continue;
      }
      if (isPermanentError(error)) {
        logger.error('❌ 403 Forbidden: This endpoint may require a paid Helius plan');
        hasMore = false;
        break;
      }
      logger.error({ err: error }, '❌ Error');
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
  filterMint?: string
): Promise<number> {
  let totalTransfers = 0;

  for (const tx of transactions) {
    if (!tx.tokenTransfers || tx.tokenTransfers.length === 0) {
      continue;
    }

    for (const transfer of tx.tokenTransfers) {
      // Filter by mint if specified
      if (filterMint && transfer.mint !== filterMint) {
        continue;
      }

      // Only process our major tokens
      if (!config.majorTokenMints.includes(transfer.mint)) {
        continue;
      }

      await storeTokenTransfer(tx, transfer);
      totalTransfers++;
    }
  }

  return totalTransfers;
}

/**
 * Store token transfer with idempotent write
 */
async function storeTokenTransfer(
  transaction: any,
  transfer: any
): Promise<void> {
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
      dataSource: 'backfilled',
    };

    await insertTransfer(transferData);
  } catch (error) {
    logger.error({ err: error }, '❌ Error storing transfer');
  }
}

/**
 * Fetch transactions from Helius Enhanced Transactions API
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
    const response = await axios.get(url, { params, timeout: 30000 });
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
 * Graceful shutdown
 */
export async function shutdown(): Promise<void> {
  // Pooled connections are managed centrally
}
