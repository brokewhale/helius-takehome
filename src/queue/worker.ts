/**
 * Queue Worker Service (functional)
 *
 * Processes messages from the queue and writes them to the database.
 * Implements retry logic with exponential backoff.
 */

import 'dotenv/config';
import { TokenTransfer } from '../types';
import { delay, getBackoffDelay } from '../utils';
import * as queue from './queue';
import { insertTransfer } from '../data';
import { query } from '../db';
import logger from '../logger';
import { config } from '../config';

const MAX_RETRIES = 5;
const PROCESSING_INTERVAL = 100; // Process every 100ms

// Module-level state
let isRunning = false;
let totalProcessed = 0;

/**
 * Initialize worker
 */
export async function initialize(): Promise<void> {
  try {
    // Recover any expired locks from previous crashes
    const recovered = await queue.recoverExpiredLocks();
    if (recovered > 0) {
      logger.info({ recovered }, '🔄 Recovered expired locks');
    }

    logger.info('✅ Queue worker initialized');
  } catch (error) {
    logger.error({ err: error }, '❌ Failed to initialize worker');
    throw error;
  }
}

/**
 * Start processing messages from queue
 */
export async function start(): Promise<void> {
  if (isRunning) {
    logger.warn('⚠️  Worker already running');
    return;
  }

  isRunning = true;
  totalProcessed = 0;
  logger.info('🚀 Queue worker started');
  logger.info('💡 Processing messages from queue...\n');

  // Start processing loop
  processLoop();
}

/**
 * Main processing loop
 */
async function processLoop(): Promise<void> {
  let processedCount = 0;
  let lastStatsTime = Date.now();

  while (isRunning) {
    try {
      // Peek & lock next message
      const result = await queue.peekAndLock();

      if (result) {
        await processMessage(result.transfer, result.lockId);
        processedCount++;
        totalProcessed++;

        // Show stats every 10 messages or every 5 seconds
        const now = Date.now();
        if (processedCount % 10 === 0 || now - lastStatsTime > 5000) {
          const queueSize = await queue.getQueueSize();
          const processingCount = await queue.getProcessingCount();

          // Get database count for verification
          try {
            const dbResult = await query(
              'SELECT COUNT(*) FROM token_transfers WHERE data_source = $1',
              ['streamed']
            );
            const dbCount = dbResult.rows[0].count;
            logger.info(
              {
                processed: totalProcessed,
                dbCount,
                queueSize,
              },
              '✅ Status'
            );
          } catch (error) {
            logger.info(
              {
                processed: totalProcessed,
                queueSize,
              },
              '✅ Status'
            );
          }
          lastStatsTime = now;
        }
      } else {
        // Queue is empty, check size and wait
        const queueSize = await queue.getQueueSize();
        if (queueSize === 0) {
          // Only log occasionally when queue is empty
          if (Math.random() < 0.05) {
            logger.debug('💤 Queue empty, waiting for messages...');
          }
        }
        await delay(PROCESSING_INTERVAL);
      }
    } catch (error) {
      logger.error({ err: error }, '❌ Error in processing loop');
      await delay(1000); // Wait before retrying
    }
  }
}

/**
 * Process a single message with retry logic
 */
async function processMessage(
  transfer: TokenTransfer,
  lockId: string,
  retryCount: number = 0
): Promise<void> {
  try {
    // Try to write to database
    await insertTransfer(transfer);

    // Success! Acknowledge the message
    await queue.acknowledge(lockId);

    if (retryCount > 0) {
      logger.info(
        {
          tokenMint: transfer.tokenMint.substring(0, 8),
          signature: transfer.signature.substring(0, 16),
          retries: retryCount,
        },
        '✅ Processed (after retries)'
      );
    }
  } catch (error: any) {
    // Check if it's a permanent error (e.g., duplicate key)
    const isPermanentError =
      error.message?.includes('duplicate key') ||
      error.message?.includes('unique constraint');

    if (isPermanentError) {
      // Duplicate - just acknowledge it
      logger.debug(
        { signature: transfer.signature },
        '⚠️  Duplicate transfer, skipping'
      );
      await queue.acknowledge(lockId);
      return;
    }

    // Temporary error - retry with backoff
    if (retryCount < MAX_RETRIES) {
      const backoffMs = getBackoffDelay(retryCount + 1);
      logger.warn(
        {
          signature: transfer.signature,
          attempt: retryCount + 1,
          maxRetries: MAX_RETRIES,
          backoffMs,
          error: error?.message,
        },
        '⚠️  Failed to process transfer, retrying'
      );

      // Release lock and put back in queue
      await queue.release(lockId, transfer);

      // Wait before retrying
      await delay(backoffMs);

      // Retry processing
      const newResult = await queue.peekAndLock();
      if (newResult && newResult.transfer.signature === transfer.signature) {
        await processMessage(
          newResult.transfer,
          newResult.lockId,
          retryCount + 1
        );
      }
    } else {
      // Max retries exceeded - log and acknowledge to prevent infinite loop
      logger.error(
        {
          signature: transfer.signature,
          retries: MAX_RETRIES,
          error: error?.message,
        },
        '❌ Failed to process transfer after max retries'
      );
      // Note: After max retries, message is acknowledged and skipped
      // Future enhancement: Move to dead letter queue for manual review
      await queue.acknowledge(lockId);
    }
  }
}

/**
 * Stop processing
 */
export async function stop(): Promise<void> {
  logger.info('🛑 Stopping queue worker...');
  isRunning = false;
  logger.info('✅ Queue worker stopped');
}

/**
 * Get queue statistics
 */
export async function getStats(): Promise<{
  queueSize: number;
  processingCount: number;
}> {
  return {
    queueSize: await queue.getQueueSize(),
    processingCount: await queue.getProcessingCount(),
  };
}

/**
 * Main entry point for worker
 */
async function main() {
  if (!config.dbUrl) {
    logger.error('❌ DATABASE_URL environment variable is required');
    process.exit(1);
  }

  await initialize();
  await start();

  // Handle graceful shutdown
  process.on('SIGINT', async () => {
    logger.info('\n🛑 Received SIGINT, shutting down...');
    await stop();
    process.exit(0);
  });

  process.on('SIGTERM', async () => {
    logger.info('\n🛑 Received SIGTERM, shutting down...');
    await stop();
    process.exit(0);
  });
}

// Run if executed directly
if (require.main === module) {
  main().catch((error) => {
    logger.error({ err: error }, '❌ Fatal error');
    process.exit(1);
  });
}
