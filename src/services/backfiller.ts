/**
 * Historical Data Backfiller (functional)
 *
 * Handles backfilling token transfer data using Enhanced Transactions API.
 *
 * Approach:
 * 1. Query each token mint address directly using Enhanced Transactions API
 * 2. Use pagination to go back in time
 * 3. Filter transactions by date range
 * 4. Extract token transfers (already parsed by API)
 * 5. Store transfers with idempotent writes
 *
 * This is much faster than getBlock approach because:
 * - Fewer API calls (one per page vs one per block + one per transaction)
 * - Token transfers are already parsed
 * - Better pagination support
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
  dateToUnixTimestamp,
} from '../utils';
import {
  insertTransfer,
  loadBackfillCheckpoint,
  saveBackfillCheckpoint,
} from '../data';
import logger from '../logger';
import { config } from '../config';

const BASE_URL = config.apiBaseUrl;
const RPC_URL = config.rpcUrl;
const BACKFILL_SERVICE = 'backfiller';

/**
 * Initialize backfiller
 */
export async function initialize(): Promise<void> {
  logger.info(
    '✅ Backfiller ready (using getTransactionsForAddress RPC with Enhanced Transactions API fallback)'
  );

  if (!config.enableBackfill) {
    logger.warn('⚠️  Backfill is disabled via ENABLE_BACKFILL feature flag');
  }
}

/**
 * Call getTransactionsForAddress RPC method
 */
async function getTransactionsForAddressRPC(
  address: string,
  options: {
    transactionDetails?: 'signatures' | 'full';
    sortOrder?: 'asc' | 'desc';
    limit?: number;
    filters?: {
      blockTime?: {
        gte?: number;
        lte?: number;
        gt?: number;
        lt?: number;
        eq?: number;
      };
      signature?: { gte?: string; lte?: string; gt?: string; lt?: string };
      status?: 'succeeded' | 'failed' | 'any';
      slot?: { gte?: number; lte?: number; gt?: number; lt?: number };
    };
    paginationToken?: string;
    encoding?: string;
    maxSupportedTransactionVersion?: number;
  }
): Promise<any> {
  const params: any = {
    transactionDetails: options.transactionDetails || 'signatures',
    sortOrder: options.sortOrder || 'desc',
    limit: options.limit || 100,
  };

  if (options.filters) {
    params.filters = options.filters;
  }

  if (options.paginationToken) {
    params.paginationToken = options.paginationToken;
  }

  if (options.encoding) {
    params.encoding = options.encoding;
  }

  if (options.maxSupportedTransactionVersion !== undefined) {
    params.maxSupportedTransactionVersion =
      options.maxSupportedTransactionVersion;
  }

  try {
    const response = await axios.post(
      `${RPC_URL}/?api-key=${config.heliusApiKey}`,
      {
        jsonrpc: '2.0',
        id: 1,
        method: 'getTransactionsForAddress',
        params: [address, params],
      },
      { timeout: 30000 }
    );

    if (response.data.error) {
      throw new Error(`RPC error: ${response.data.error.message}`);
    }

    return response.data.result;
  } catch (error: any) {
    if (axios.isAxiosError(error)) {
      const status = error.response?.status;
      if (status === 403 || status === 401) {
        throw new Error(
          'getTransactionsForAddress not available (requires Developer plan or higher)'
        );
      }
    }
    throw error;
  }
}

/**
 * Find boundary signature for a specific date
 * Returns the signature of the first transaction found for the target date
 */
async function findBoundarySignature(
  address: string,
  targetDate: Date,
  direction: 'start' | 'end'
): Promise<string | null> {
  const targetUnix = dateToUnixTimestamp(targetDate);
  const sortOrder = direction === 'start' ? 'asc' : 'desc';

  // For start: find oldest transaction >= target date
  // For end: find newest transaction <= target date
  const blockTimeFilter =
    direction === 'start' ? { gte: targetUnix } : { lte: targetUnix };

  try {
    const result: any = await getTransactionsForAddressRPC(address, {
      transactionDetails: 'signatures',
      sortOrder,
      limit: 5,
      filters: {
        blockTime: blockTimeFilter,
      },
    });

    if (!result || !result.data || result.data.length === 0) {
      return null;
    }

    // Return the first signature (oldest for start, newest for end)
    const firstTx = result.data[0];
    return firstTx.signature || null;
  } catch (error: any) {
    // Expected error: RPC method not available on free plan
    const isExpectedError =
      error.message?.includes('not available') ||
      error.message?.includes('403') ||
      error.message?.includes('401');

    if (isExpectedError) {
      // Log at debug level - this is expected behavior
      logger.debug(
        { address: address.substring(0, 8) },
        'RPC method not available (expected on free plan)'
      );
    } else {
      // Unexpected error - log as warning
      logger.warn(
        {
          address: address.substring(0, 8),
          error: error.message,
        },
        '⚠️  Failed to find boundary signature'
      );
    }
    return null;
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
 * Main backfill function - Using Enhanced Transactions API (much faster than getBlock)
 * Queries each token mint directly for transactions with token transfers
 */
export async function backfillLast30Days(): Promise<void> {
  if (!config.enableBackfill) {
    logger.warn('⚠️  Backfill is disabled via ENABLE_BACKFILL feature flag');
    return;
  }

  const { start: startDate, end: endDate } = getBackfillDateRange();

  logger.info(
    {
      startDate: startDate.toISOString().split('T')[0],
      endDate: endDate.toISOString().split('T')[0],
    },
    '📅 Starting backfill'
  );

  let totalTransfers = 0;

  // Process each token mint
  for (const tokenMint of config.majorTokenMints) {
    try {
      logger.info(
        { tokenMint: tokenMint.substring(0, 8) },
        '🪙 Processing token mint'
      );

      // Check for checkpoint
      const checkpointDate = await loadBackfillCheckpoint(
        BACKFILL_SERVICE,
        tokenMint
      );
      let actualStartDate = startDate;

      if (checkpointDate) {
        if (checkpointDate >= endDate) {
          logger.info(
            {
              checkpointDate,
              endDate,
            },
            '📌 Checkpoint is at or past end date, skipping this token mint'
          );
          continue;
        }
        if (checkpointDate > startDate && checkpointDate < endDate) {
          logger.info(
            {
              checkpointDate,
              originalStartDate: startDate,
            },
            '📌 Found checkpoint, resuming from checkpoint date'
          );
          actualStartDate = checkpointDate;
        }
      }

      const transfers = await backfillTokenMint(
        tokenMint,
        actualStartDate,
        endDate
      );
      totalTransfers += transfers;

      // Save checkpoint after successful completion
      await saveBackfillCheckpoint(BACKFILL_SERVICE, tokenMint, endDate).catch(
        () => {
          // Checkpoint save failure is non-critical
        }
      );

      await delay(1000); // Rate limiting between tokens
    } catch (error: any) {
      logger.error(
        {
          tokenMint: tokenMint.substring(0, 8),
          error: error.message,
        },
        '❌ Error backfilling token mint, continuing to next'
      );
    }
  }

  logger.info(
    {
      totalTransfers,
      tokensProcessed: config.majorTokenMints.length,
    },
    '✅ Backfill completed!'
  );
}

/**
 * Backfill a token mint using getTransactionsForAddress RPC (with Enhanced Transactions API fallback)
 */
async function backfillTokenMint(
  tokenMint: string,
  startDate: Date,
  endDate: Date
): Promise<number> {
  // Try getTransactionsForAddress RPC first
  try {
    return await backfillTokenMintWithRPC(tokenMint, startDate, endDate);
  } catch (error: any) {
    // If RPC method fails (not available, 403, etc.), fall back to Enhanced Transactions API
    if (
      error.message?.includes('not available') ||
      error.message?.includes('403') ||
      error.message?.includes('401')
    ) {
      logger.info(
        { tokenMint: tokenMint.substring(0, 8) },
        'ℹ️  RPC method not available, using Enhanced Transactions API'
      );
      return await backfillTokenMintWithEnhancedAPI(
        tokenMint,
        startDate,
        endDate
      );
    }
    // Re-throw other errors
    throw error;
  }
}

/**
 * Backfill using getTransactionsForAddress RPC method
 */
async function backfillTokenMintWithRPC(
  tokenMint: string,
  startDate: Date,
  endDate: Date
): Promise<number> {
  logger.info(
    { tokenMint: tokenMint.substring(0, 8) },
    '🔄 Attempting getTransactionsForAddress RPC...'
  );

  // Phase 1: Find boundary signatures
  const startSignature = await findBoundarySignature(
    tokenMint,
    startDate,
    'start'
  );
  const endSignature = await findBoundarySignature(tokenMint, endDate, 'end');

  if (!startSignature || !endSignature) {
    logger.info(
      { tokenMint: tokenMint.substring(0, 8) },
      'ℹ️  RPC method not available, using Enhanced Transactions API'
    );
    return await backfillTokenMintWithEnhancedAPI(
      tokenMint,
      startDate,
      endDate
    );
  }

  logger.info(
    {
      startSignature: startSignature.substring(0, 16) + '...',
      endSignature: endSignature.substring(0, 16) + '...',
    },
    '✅ Boundary signatures found'
  );

  // Phase 2: Query full date range with pagination
  const startUnix = dateToUnixTimestamp(startDate);
  const endUnix = dateToUnixTimestamp(endDate);
  let paginationToken: string | undefined = undefined;
  let totalTransfers = 0;
  let page = 0;
  let lastProcessedDate = endDate;

  while (page < 1000) {
    try {
      const result: any = await getTransactionsForAddressRPC(tokenMint, {
        transactionDetails: 'full',
        sortOrder: 'asc',
        limit: 100, // Max for full transactions
        filters: {
          blockTime: { gte: startUnix, lte: endUnix },
          signature: { gte: startSignature, lte: endSignature },
          status: 'succeeded', // Only successful transactions
        },
        paginationToken,
        encoding: 'jsonParsed',
        maxSupportedTransactionVersion: 0,
      });

      if (!result || !result.data || result.data.length === 0) {
        logger.info('✅ No more transactions in date range');
        break;
      }

      const transactions = result.data;
      logger.info(
        {
          page: page + 1,
          transactions: transactions.length,
          paginationToken: result.paginationToken ? 'yes' : 'no',
        },
        '📄 Page'
      );

      // Phase 3: Process and store
      const transfers = await processTransactions(transactions, tokenMint);
      totalTransfers += transfers;

      // Update last processed date
      if (transactions.length > 0) {
        const timestamps: number[] = transactions
          .map((tx: any) => parseTimestamp(tx))
          .filter((ts: number | null): ts is number => ts !== null);
        if (timestamps.length > 0) {
          const latestTimestamp = Math.max(...timestamps);
          lastProcessedDate = new Date(latestTimestamp * 1000);
        }
      }

      // Save checkpoint periodically
      if (page % 10 === 0) {
        await saveBackfillCheckpoint(
          BACKFILL_SERVICE,
          tokenMint,
          lastProcessedDate
        ).catch(() => {});
      }

      // Check if we have more pages
      paginationToken = result.paginationToken;
      if (!paginationToken) {
        logger.info('✅ Reached end of pagination');
        break;
      }

      page++;
      await delay(200); // Rate limiting
    } catch (error: any) {
      if (isRateLimit(error)) {
        await handleRateLimit(delay);
        continue;
      }
      logger.error({ err: error }, '❌ Error fetching transactions via RPC');
      throw error;
    }
  }

  logger.info(
    {
      tokenMint: tokenMint.substring(0, 8),
      totalTransfers,
    },
    '✅ Completed'
  );
  return totalTransfers;
}

/**
 * Backfill using Enhanced Transactions API (fallback)
 */
async function backfillTokenMintWithEnhancedAPI(
  tokenMint: string,
  startDate: Date,
  endDate: Date
): Promise<number> {
  logger.info(
    { tokenMint: tokenMint.substring(0, 8) },
    '📥 Fetching transactions...'
  );

  let before: string | undefined = undefined;
  let totalTransfers = 0;
  let hasMore = true;
  let page = 0;
  let lastProcessedDate = endDate;

  while (hasMore && page < 1000) {
    try {
      const url = `${BASE_URL}/addresses/${tokenMint}/transactions`;
      const params: any = {
        'api-key': config.heliusApiKey,
        type: 'TRANSFER',
      };

      if (before) {
        params.before = before;
      }

      const response = await axios.get(url, { params, timeout: 30000 });
      const transactions = response.data || [];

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

      if (page % 10 === 0 || page === 0) {
        logger.info(
          {
            page: page + 1,
            total: transactions.length,
            filtered: filteredTransactions.length,
            transfers: totalTransfers,
          },
          '📄 Processing page'
        );
      }

      // Process transactions
      const transfers = await processTransactions(
        filteredTransactions,
        tokenMint
      );
      totalTransfers += transfers;

      // Update last processed date for checkpoint
      if (filteredTransactions.length > 0) {
        const timestamps = filteredTransactions
          .map((tx) => parseTimestamp(tx))
          .filter((ts) => ts !== null) as number[];
        if (timestamps.length > 0) {
          const latestTimestamp = Math.max(...timestamps);
          lastProcessedDate = new Date(latestTimestamp * 1000);
        }
      }

      // Save checkpoint periodically
      if (page % 10 === 0) {
        await saveBackfillCheckpoint(
          BACKFILL_SERVICE,
          tokenMint,
          lastProcessedDate
        ).catch(() => {});
      }

      // Check if we've reached the start date
      const lastTx = transactions[transactions.length - 1];
      const lastTxTimestamp = parseTimestamp(lastTx);
      if (lastTxTimestamp) {
        const lastTxDate = new Date(lastTxTimestamp * 1000);
        if (lastTxDate < startDate) {
          logger.info(
            { startDate },
            '✅ Reached start date, stopping backfill'
          );
          hasMore = false;
          break;
        }
      }

      // Update pagination cursor
      before = lastTx.signature;
      page++;
      await delay(200); // Rate limiting
    } catch (error: any) {
      if (isRateLimit(error)) {
        await handleRateLimit(delay);
        continue;
      }
      logger.error({ error: error.message }, '❌ Error fetching transactions');
      hasMore = false;
    }
  }

  logger.info(
    {
      tokenMint: tokenMint.substring(0, 8),
      totalTransfers,
      pages: page + 1,
    },
    '✅ Completed'
  );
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
    // Ignore duplicates (ON CONFLICT DO NOTHING)
  }
}

/**
 * Backfill for a specific account address
 * Uses getTransactionsForAddress RPC (with Enhanced Transactions API fallback)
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

  logger.info(
    { accountAddress, startDate, endDate },
    '📅 Backfilling account using getTransactionsForAddress RPC'
  );

  // Check for checkpoint
  const checkpointDate = await loadBackfillCheckpoint(
    BACKFILL_SERVICE,
    accountAddress
  );
  let actualStartDate = startDate;

  if (checkpointDate) {
    if (checkpointDate >= endDate) {
      logger.info(
        {
          checkpointDate,
          endDate,
        },
        '📌 Checkpoint is at or past end date, backfill already completed'
      );
      return;
    }
    if (checkpointDate > startDate && checkpointDate < endDate) {
      logger.info(
        {
          checkpointDate,
          originalStartDate: startDate,
        },
        '📌 Found checkpoint, resuming from checkpoint date'
      );
      actualStartDate = checkpointDate;
    }
  }

  // Try getTransactionsForAddress RPC first
  try {
    await backfillAccountWithRPC(accountAddress, actualStartDate, endDate);
  } catch (error: any) {
    // If RPC method fails, fall back to Enhanced Transactions API
    if (
      error.message?.includes('not available') ||
      error.message?.includes('403') ||
      error.message?.includes('401')
    ) {
      logger.warn(
        { err: error },
        '⚠️  getTransactionsForAddress not available, falling back to Enhanced Transactions API'
      );
      await backfillAccountWithEnhancedAPI(
        accountAddress,
        actualStartDate,
        endDate
      );
    } else {
      throw error;
    }
  }
}

/**
 * Backfill account using getTransactionsForAddress RPC method
 */
async function backfillAccountWithRPC(
  accountAddress: string,
  startDate: Date,
  endDate: Date
): Promise<void> {
  logger.info('🔄 Using getTransactionsForAddress RPC');

  // Phase 1: Find boundary signatures
  logger.info('🔍 Finding boundary signatures...');
  const startSignature = await findBoundarySignature(
    accountAddress,
    startDate,
    'start'
  );
  const endSignature = await findBoundarySignature(
    accountAddress,
    endDate,
    'end'
  );

  if (!startSignature || !endSignature) {
    logger.warn(
      '⚠️  Could not find boundary signatures, falling back to Enhanced Transactions API'
    );
    await backfillAccountWithEnhancedAPI(accountAddress, startDate, endDate);
    return;
  }

  logger.info(
    {
      startSignature: startSignature.substring(0, 16) + '...',
      endSignature: endSignature.substring(0, 16) + '...',
    },
    '✅ Boundary signatures found'
  );

  // Phase 2: Query full date range with pagination
  const startUnix = dateToUnixTimestamp(startDate);
  const endUnix = dateToUnixTimestamp(endDate);
  let paginationToken: string | undefined = undefined;
  let totalTransfers = 0;
  let page = 0;
  let lastProcessedDate = endDate;

  while (page < 1000) {
    try {
      const result: any = await getTransactionsForAddressRPC(accountAddress, {
        transactionDetails: 'full',
        sortOrder: 'asc',
        limit: 100,
        filters: {
          blockTime: { gte: startUnix, lte: endUnix },
          signature: { gte: startSignature, lte: endSignature },
          status: 'succeeded',
        },
        paginationToken,
        encoding: 'jsonParsed',
        maxSupportedTransactionVersion: 0,
      });

      if (!result || !result.data || result.data.length === 0) {
        logger.info('✅ No more transactions in date range');
        break;
      }

      const transactions = result.data;
      logger.info(
        {
          page: page + 1,
          transactions: transactions.length,
          paginationToken: result.paginationToken ? 'yes' : 'no',
        },
        '📄 Page'
      );

      // Phase 3: Process and store
      const transfers = await processTransactions(transactions);
      totalTransfers += transfers;

      // Update last processed date
      if (transactions.length > 0) {
        const timestamps = transactions
          .map((tx: any) => parseTimestamp(tx))
          .filter((ts: number | null): ts is number => ts !== null);
        if (timestamps.length > 0) {
          const latestTimestamp = Math.max(...timestamps);
          lastProcessedDate = new Date(latestTimestamp * 1000);
        }
      }

      // Save checkpoint periodically
      if (page % 10 === 0) {
        await saveBackfillCheckpoint(
          BACKFILL_SERVICE,
          accountAddress,
          lastProcessedDate
        ).catch(() => {});
      }

      // Check if we have more pages
      paginationToken = result.paginationToken;
      if (!paginationToken) {
        logger.info('✅ Reached end of pagination');
        break;
      }

      page++;
      await delay(200); // Rate limiting
    } catch (error: any) {
      if (isRateLimit(error)) {
        await handleRateLimit(delay);
        continue;
      }
      logger.error({ err: error }, '❌ Error fetching transactions via RPC');
      throw error;
    }
  }

  // Final checkpoint
  await saveBackfillCheckpoint(BACKFILL_SERVICE, accountAddress, endDate);

  logger.info({ totalTransfers }, '✅ Backfill completed (RPC)');
}

/**
 * Backfill account using Enhanced Transactions API (fallback)
 */
async function backfillAccountWithEnhancedAPI(
  accountAddress: string,
  startDate: Date,
  endDate: Date
): Promise<void> {
  logger.info('🔄 Using Enhanced Transactions API (fallback)');

  let before: string | undefined = undefined;
  let totalTransfers = 0;
  let hasMore = true;
  let page = 0;
  let lastProcessedDate = endDate;

  while (hasMore && page < 1000) {
    try {
      const url = `${BASE_URL}/addresses/${accountAddress}/transactions`;
      const params: any = {
        'api-key': config.heliusApiKey,
        type: 'TRANSFER',
      };

      if (before) {
        params.before = before;
      }

      const response = await axios.get(url, { params, timeout: 30000 });
      const transactions = response.data || [];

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

      logger.info(
        {
          page: page + 1,
          total: transactions.length,
          filtered: filteredTransactions.length,
        },
        '📄 Page (Enhanced API)'
      );

      // Process transactions
      const transfers = await processTransactions(filteredTransactions);
      totalTransfers += transfers;

      // Update last processed date
      if (filteredTransactions.length > 0) {
        const timestamps = filteredTransactions
          .map((tx) => parseTimestamp(tx))
          .filter((ts) => ts !== null) as number[];
        if (timestamps.length > 0) {
          const latestTimestamp = Math.max(...timestamps);
          lastProcessedDate = new Date(latestTimestamp * 1000);
        }
      }

      // Save checkpoint periodically
      if (page % 10 === 0) {
        await saveBackfillCheckpoint(
          BACKFILL_SERVICE,
          accountAddress,
          lastProcessedDate
        ).catch(() => {});
      }

      // Check if we've reached the start date
      const lastTx = transactions[transactions.length - 1];
      const lastTxTimestamp = parseTimestamp(lastTx);
      if (lastTxTimestamp) {
        const lastTxDate = new Date(lastTxTimestamp * 1000);
        if (lastTxDate < startDate) {
          logger.info(
            { startDate },
            '✅ Reached start date, stopping backfill'
          );
          hasMore = false;
          break;
        }
      }

      // Update pagination cursor
      before = lastTx.signature;
      page++;
      await delay(200); // Rate limiting
    } catch (error: any) {
      if (isRateLimit(error)) {
        await handleRateLimit(delay);
        continue;
      }
      logger.error({ error: error.message }, '❌ Error fetching transactions');
      hasMore = false;
    }
  }

  // Final checkpoint
  await saveBackfillCheckpoint(BACKFILL_SERVICE, accountAddress, endDate);

  logger.info({ totalTransfers }, '✅ Backfill completed (Enhanced API)');
}

/**
 * Graceful shutdown
 */
export async function shutdown(): Promise<void> {
  // Pooled connections are managed centrally
}
