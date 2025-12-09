/**
 * Token Transfer Indexer
 *
 * Real-time streaming of token transfers via polling.
 * Stores transfers in PostgreSQL (via queue or direct writes).
 * Includes checkpointing for failure recovery.
 */

import axios from 'axios';
import { TokenTransfer } from '../types';
import {
  parseTimestamp,
  extractAmount,
  extractDecimals,
  extractAccounts,
  delay,
  isRateLimit,
  handleRateLimit,
} from '../utils';
import * as queue from '../queue/queue';
import { insertTransfer, loadCheckpoint, saveCheckpoint } from '../data';
import logger from '../logger';
import { config } from '../config';

const RPC_URL = config.rpcUrl;
const BASE_URL = config.apiBaseUrl;

// Module-level state
let lastProcessedSlot: number | null = null;
let isStreaming = false;
let eventCount = 0;
let hasLoggedDebug = false;
let queueAvailable = false;
let redisFailureCount = 0;
let fallbackMode = false;
let redisReconnectInterval: NodeJS.Timeout | null = null;

/**
 * Initialize queue with fallback detection
 */
async function initializeQueue(): Promise<void> {
  try {
    // Test connection
    try {
      const size = await Promise.race([
        queue.getQueueSize(),
        new Promise<number>((_, reject) =>
          setTimeout(() => reject(new Error('Redis timeout')), 2000)
        ),
      ]);

      queueAvailable = true;
      fallbackMode = false;
      redisFailureCount = 0;
      logger.info({ queueSize: size }, 'Message queue enabled');

      // Start monitoring Redis connection
      startRedisMonitoring();
    } catch (error: any) {
      logger.error({ err: error }, 'Failed to connect to Redis');
      handleRedisFailure();
    }
  } catch (error: any) {
    logger.error({ err: error }, 'Failed to initialize queue');
    handleRedisFailure();
  }
}

/**
 * Handle Redis failure - switch to fallback mode (non-blocking)
 */
function handleRedisFailure(): void {
  redisFailureCount++;
  queueAvailable = false;

  if (!fallbackMode) {
    fallbackMode = true;
    logger.warn(
      'Redis unavailable - switching to fallback mode (direct DB writes)'
    );
    logger.warn(
      'Data will be written directly to database until Redis recovers'
    );
  }

  // Schedule Redis reconnection attempt (non-blocking)
  scheduleRedisReconnect();
}

/**
 * Start monitoring Redis connection health
 */
function startRedisMonitoring(): void {
  // Check Redis health every 30 seconds
  if (redisReconnectInterval) {
    clearInterval(redisReconnectInterval);
  }

  redisReconnectInterval = setInterval(async () => {
    if (!queueAvailable) {
      try {
        await Promise.race([
          queue.getQueueSize(),
          new Promise<number>((_, reject) =>
            setTimeout(() => reject(new Error('Redis timeout')), 2000)
          ),
        ]);

        // Redis is back!
        if (fallbackMode) {
          logger.info('Redis recovered - switching back to queue mode');
          queueAvailable = true;
          fallbackMode = false;
          redisFailureCount = 0;
        }
      } catch (error) {
        // Redis still down, stay in fallback mode
        if (redisFailureCount % 10 === 0) {
          logger.warn(
            { failures: redisFailureCount },
            'Redis still unavailable'
          );
        }
      }
    }
  }, 30000); // Check every 30 seconds
}

/**
 * Schedule Redis reconnection attempt
 */
function scheduleRedisReconnect(): void {
  // Exponential backoff: 5s, 10s, 20s, 30s (max)
  const reconnectDelay = Math.min(
    5000 * Math.pow(2, Math.min(redisFailureCount - 1, 3)),
    30000
  );

  setTimeout(async () => {
    if (!queueAvailable) {
      try {
        const size = await Promise.race([
          queue.getQueueSize(),
          new Promise<number>((_, reject) =>
            setTimeout(() => reject(new Error('Redis timeout')), 2000)
          ),
        ]);

        // Redis is back!
        logger.info('Redis reconnected - switching back to queue mode');
        queueAvailable = true;
        fallbackMode = false;
        redisFailureCount = 0;
      } catch (error) {
        // Still down, will retry again
        scheduleRedisReconnect();
      }
    }
  }, reconnectDelay);
}

/**
 * Initialize the indexer
 */
/**
 * Get initial slot based on start mode configuration
 */
async function getInitialSlot(): Promise<number | null> {
  // First, try to load checkpoint if mode is 'checkpoint'
  if (config.startMode === 'checkpoint') {
    const checkpointSlot = await loadCheckpoint('transfer_indexer');
    if (checkpointSlot) {
      logger.info(
        { slot: checkpointSlot },
        'Found checkpoint, resuming from slot'
      );
      return checkpointSlot;
    }
    logger.info('No checkpoint found');
  }

  // Handle different start modes
  if (config.startMode === 'latest') {
    // For 'latest' mode, we'll determine the slot when streaming actually starts
    // (in startStreaming()) to ensure we get the most current slot
    // Return null here, and it will be set in startStreaming()
    logger.info('Latest mode: slot will be determined when streaming starts');
    return null;
  }

  if (config.startMode === 'slot' && config.startSlot !== undefined) {
    logger.info({ slot: config.startSlot }, 'Starting from configured slot');
    return config.startSlot;
  }

  if (config.startMode === 'date' && config.startDate) {
    // For date mode, we'll filter by timestamp in the processing logic
    // Return null to indicate we should filter by date instead of slot
    logger.info({ date: config.startDate }, 'Starting from configured date');
    return null;
  }

  // Default: if checkpoint mode but no checkpoint, determine slot when streaming starts
  if (config.startMode === 'checkpoint') {
    logger.info(
      'No checkpoint found, will determine starting slot when streaming starts'
    );
    return null;
  }

  return null;
}

export async function initialize(): Promise<void> {
  try {
    if (config.useQueue && !fallbackMode) {
      await initializeQueue();
      logger.info('Using message queue - database available for fallback');
    }

    // Determine initial slot based on start mode
    logger.info(
      { startMode: config.startMode },
      'Determining starting point...'
    );
    lastProcessedSlot = await getInitialSlot();

    if (lastProcessedSlot !== null) {
      logger.info({ slot: lastProcessedSlot }, 'Starting from slot');
    } else {
      logger.info('Starting from beginning (will process all transactions)');
    }
    logger.info('Initialization complete\n');
  } catch (error) {
    logger.error({ err: error }, 'Failed to initialize');
    throw error;
  }
}

/**
 * Start streaming token transfers using polling
 */
export async function startStreaming(): Promise<void> {
  if (isStreaming) {
    logger.warn('Already streaming');
    return;
  }

  isStreaming = true;
  logger.info('Starting token transfer stream...');
  logger.info(
    'Note: Using polling mode (Enhanced WebSockets may require premium plan)'
  );

  // If startMode is 'latest', determine the current slot right now (not during initialize)
  // This ensures we get the most current slot when streaming actually starts
  if (config.startMode === 'latest' && lastProcessedSlot === null) {
    try {
      logger.info('Determining latest slot for "latest" mode...');
      const currentSlotResponse = await axios.post(
        `${RPC_URL}/?api-key=${config.heliusApiKey}`,
        {
          jsonrpc: '2.0',
          id: 1,
          method: 'getSlot',
        },
        { timeout: 5000 }
      );
      const currentSlot = currentSlotResponse.data.result;
      lastProcessedSlot = currentSlot;
      logger.info(
        { slot: currentSlot },
        'Determined latest slot (only new transactions will be processed)'
      );
    } catch (error) {
      logger.error(
        { err: error },
        'Failed to get current slot for latest mode'
      );
      throw error;
    }
  }

  try {
    await startPolling();
  } catch (error: any) {
    logger.error({ err: error }, 'Failed to start polling');
    isStreaming = false;
    throw error;
  }
}

/**
 * Start polling for new transactions
 */
async function startPolling(): Promise<void> {
  // If lastProcessedSlot is still null (e.g., 'latest' or 'checkpoint' mode without checkpoint),
  // determine it now right before polling starts
  if (lastProcessedSlot === null) {
    try {
      logger.info('Determining current slot before starting to poll...');
      const currentSlotResponse = await axios.post(
        `${RPC_URL}/?api-key=${config.heliusApiKey}`,
        {
          jsonrpc: '2.0',
          id: 1,
          method: 'getSlot',
        },
        { timeout: 5000 }
      );
      const currentSlot = currentSlotResponse.data.result;
      lastProcessedSlot = currentSlot;
      logger.info(
        { slot: currentSlot },
        'Starting from current slot (only new transactions)'
      );
    } catch (error) {
      logger.error({ err: error }, 'Failed to get current slot');
      throw error;
    }
  }

  logger.info(
    {
      slot: lastProcessedSlot,
    },
    'Starting polling mode'
  );

  const pollInterval = config.pollingIntervalMs;
  let lastCheckedSlot = lastProcessedSlot || 0;
  let pollCount = 0;
  let lastPollTime = Date.now();

  const poll = async () => {
    if (!isStreaming) return;

    pollCount++;
    const pollStartTime = Date.now();
    const timeSinceLastPoll = Math.round((pollStartTime - lastPollTime) / 1000);
    lastPollTime = pollStartTime;

    logger.info(
      {
        poll: pollCount,
        timeSinceLastPoll,
      },
      'Poll'
    );

    try {
      // Get current slot
      const currentSlotResponse = await axios.post(
        `${RPC_URL}/?api-key=${config.heliusApiKey}`,
        {
          jsonrpc: '2.0',
          id: 1,
          method: 'getSlot',
        },
        { timeout: 5000 }
      );

      const currentSlot = currentSlotResponse.data.result;
      logger.debug(
        {
          currentSlot,
          lastProcessed: lastCheckedSlot || 'none',
        },
        'Current slot'
      );

      let totalTransactionsFound = 0;
      let totalTransfersStored = 0;

      // For each token, check for new transactions
      for (const tokenMint of config.majorTokenMints) {
        try {
          logger.debug(
            { tokenMint: tokenMint.substring(0, 8) },
            'Checking token'
          );

          // Use Helius RPC endpoint with Enhanced Transactions API
          // Increased timeout for devnet (30 seconds)
          const response = await axios.get(
            `${BASE_URL}/addresses/${tokenMint}/transactions`,
            {
              params: {
                'api-key': config.heliusApiKey,
                type: 'TRANSFER',
                limit: 100,
              },
              timeout: 30000, // 30 seconds for devnet
            }
          );

          // Handle different response formats
          let transactions = response.data || [];
          if (transactions && !Array.isArray(transactions)) {
            transactions =
              transactions.transactions || transactions.items || [];
          }

          totalTransactionsFound += transactions.length;
          logger.debug({ count: transactions.length }, 'Found transactions');

          // Log API response structure on first run
          if (eventCount === 0 && !hasLoggedDebug && transactions.length > 0) {
            const sampleTx = transactions[0];
            logger.info(
              {
                slot: sampleTx.slot,
                transfers: sampleTx.tokenTransfers?.length || 0,
              },
              'API Response format confirmed'
            );
            hasLoggedDebug = true;
          }

          let processedCount = 0;
          let skippedCount = 0;

          for (const tx of transactions) {
            // Determine if we should process this transaction
            let shouldProcess = false;

            // If startMode is 'date', filter by timestamp
            if (
              config.startMode === 'date' &&
              config.startDate &&
              !lastCheckedSlot
            ) {
              const startDate = new Date(config.startDate);
              const txTimestamp = parseTimestamp(tx);
              if (txTimestamp) {
                const txDate = new Date(txTimestamp * 1000);
                shouldProcess = txDate >= startDate;
              } else {
                // If no timestamp, skip
                shouldProcess = false;
              }
            } else {
              // Otherwise, filter by slot
              // If lastCheckedSlot is null, it means we're starting fresh - only process new transactions
              // If lastCheckedSlot exists, process transactions newer than it
              if (lastCheckedSlot === null) {
                // Starting fresh - only process transactions from now onwards
                // Compare with current slot to avoid processing old transactions
                shouldProcess = tx.slot && tx.slot >= currentSlot;
              } else {
                // Resuming - process transactions newer than last checkpoint
                shouldProcess = tx.slot && tx.slot > lastCheckedSlot;
              }
            }

            if (shouldProcess) {
              const transfersInTx = await processTransactionFromAPI(tx);
              totalTransfersStored += transfersInTx;
              processedCount++;
              if (tx.slot) {
                lastCheckedSlot =
                  lastCheckedSlot === null
                    ? tx.slot
                    : Math.max(lastCheckedSlot, tx.slot);
              }
            } else {
              skippedCount++;
            }
          }

          if (processedCount > 0) {
            logger.info(
              {
                processed: processedCount,
                transfers: totalTransfersStored,
                fallbackMode: fallbackMode || !queueAvailable,
              },
              'Processed transactions'
            );
          } else if (skippedCount > 0) {
            logger.debug({ skipped: skippedCount }, 'Skipped transactions');
          }
        } catch (error: any) {
          if (isRateLimit(error)) {
            logger.debug('Rate limited, waiting...');
            await handleRateLimit(delay);
          } else {
            logger.error({ err: error }, 'Error');
          }
        }
      }

      // Show summary
      const queueSize = config.useQueue ? await queue.getQueueSize() : 0;
      logger.info(
        {
          poll: pollCount,
          currentSlot,
          lastProcessedSlot: lastCheckedSlot,
          transactionsFound: totalTransactionsFound,
          transfersStored: totalTransfersStored,
          fallbackMode: fallbackMode || !queueAvailable,
          queueSize,
        },
        'Poll Summary'
      );

      // Save checkpoint after each poll (using actual last processed slot, not current slot)
      // Only save if we've actually processed something and have a valid slot
      if (lastCheckedSlot !== null && lastCheckedSlot > 0) {
        await saveCheckpoint('transfer_indexer', lastCheckedSlot);
        logger.debug({ slot: lastCheckedSlot }, 'Checkpoint saved after poll');
      }
    } catch (error: any) {
      logger.error({ err: error }, 'Polling error');
    }

    // Schedule next poll
    if (isStreaming) {
      setTimeout(poll, pollInterval);
    }
  };

  // Start polling immediately
  logger.info('Starting first poll in 2 seconds...\n');
  setTimeout(poll, 2000);
}

/**
 * Process transaction from Enhanced Transactions API
 */
async function processTransactionFromAPI(transaction: any): Promise<number> {
  let transferCount = 0;
  try {
    if (
      !transaction.tokenTransfers ||
      transaction.tokenTransfers.length === 0
    ) {
      return 0;
    }

    const timestamp = parseTimestamp(transaction);
    if (!timestamp) {
      logger.warn(
        { signature: transaction.signature },
        'Skipping transaction: missing timestamp'
      );
      return 0;
    }

    for (const transfer of transaction.tokenTransfers) {
      if (!config.majorTokenMints.includes(transfer.mint)) {
        continue;
      }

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
        dataSource: 'streamed',
      };

      await storeTransfer(transferData);
      eventCount++;
      transferCount++;

      // Save checkpoint periodically (in addition to after each poll)
      if (eventCount % config.checkpointInterval === 0) {
        await saveCheckpoint('transfer_indexer', transferData.slot);
        logger.debug(
          {
            slot: transferData.slot,
            events: eventCount,
          },
          'Checkpoint saved (periodic)'
        );
      }
    }
  } catch (error) {
    logger.error({ err: error }, 'Error processing transaction');
  }
  return transferCount;
}

/**
 * Store a token transfer (queue with automatic fallback to DB)
 */
async function storeTransfer(transfer: TokenTransfer): Promise<void> {
  // Try queue first if available
  if (config.useQueue && queueAvailable && !fallbackMode) {
    try {
      // Use Promise.race with timeout to prevent hanging
      const timeoutPromise = new Promise<never>((_, reject) => {
        setTimeout(() => reject(new Error('Redis timeout')), 2000);
      });

      await Promise.race([queue.enqueue(transfer), timeoutPromise]);
      // Successfully enqueued
      return;
    } catch (error: any) {
      // Queue failed or timed out - switch to fallback (non-blocking)
      if (!fallbackMode) {
        handleRedisFailure(); // Don't await - non-blocking
      }
      // Fall through to direct DB write
    }
  }

  // Fallback: Direct DB write (queue unavailable or disabled)
  try {
    await insertTransfer(transfer);
  } catch (error: any) {
    logger.error(
      { err: error, signature: transfer.signature },
      'Failed to store transfer (both queue and DB failed)'
    );
  }
}

/**
 * Graceful shutdown
 */
export async function shutdown(): Promise<void> {
  logger.info('Shutting down indexer...');
  isStreaming = false;

  if (redisReconnectInterval) {
    clearInterval(redisReconnectInterval);
  }

  logger.info('Shutdown complete');
}
