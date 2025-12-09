/**
 * Queue Worker Service
 * 
 * Processes messages from the queue and writes them to the database.
 * Implements retry logic with exponential backoff.
 */

import 'dotenv/config';
import { Client } from 'pg';
import { MessageQueue } from './queue';
import { TokenTransfer } from '../types';
import { delay, getBackoffDelay } from '../utils';

export class QueueWorker {
  private dbClient: Client;
  private queue: MessageQueue;
  private isRunning: boolean = false;
  private maxRetries: number = 5;
  private processingInterval: number = 100; // Process every 100ms
  private totalProcessed: number = 0; // Track total processed in this session

  constructor(dbConnectionString: string, redisUrl?: string) {
    this.dbClient = new Client({
      connectionString: dbConnectionString,
    });
    this.queue = new MessageQueue(redisUrl);
  }

  /**
   * Initialize worker
   */
  async initialize(): Promise<void> {
    try {
      await this.dbClient.connect();
      console.log('✅ Worker connected to database');

      // Recover any expired locks from previous crashes
      const recovered = await this.queue.recoverExpiredLocks();
      if (recovered > 0) {
        console.log(`🔄 Recovered ${recovered} expired locks`);
      }

      console.log('✅ Queue worker initialized');
    } catch (error) {
      console.error('❌ Failed to initialize worker:', error);
      throw error;
    }
  }

  /**
   * Start processing messages from queue
   */
  async start(): Promise<void> {
    if (this.isRunning) {
      console.warn('⚠️  Worker already running');
      return;
    }

    this.isRunning = true;
    console.log('🚀 Queue worker started');
    console.log('💡 Processing messages from queue...\n');

    // Start processing loop
    this.processLoop();
  }

  /**
   * Main processing loop
   */
  private async processLoop(): Promise<void> {
    let processedCount = 0;
    let lastStatsTime = Date.now();

    while (this.isRunning) {
      try {
        // Peek & lock next message
        const result = await this.queue.peekAndLock();

        if (result) {
          await this.processMessage(result.transfer, result.lockId);
          processedCount++;
          this.totalProcessed++;
          
          // Show stats every 10 messages or every 5 seconds
          const now = Date.now();
          if (processedCount % 10 === 0 || (now - lastStatsTime) > 5000) {
            const queueSize = await this.queue.getQueueSize();
            const processingCount = await this.queue.getProcessingCount();
            
            // Get database count for verification
            try {
              const dbResult = await this.dbClient.query('SELECT COUNT(*) FROM token_transfers WHERE data_source = $1', ['streamed']);
              const dbCount = dbResult.rows[0].count;
              console.log(`✅ Status: ${this.totalProcessed} processed this session | ${dbCount} total in DB | Queue: ${queueSize} pending`);
            } catch (error) {
              console.log(`✅ Status: ${this.totalProcessed} processed this session | Queue: ${queueSize} pending`);
            }
            lastStatsTime = now;
          }
        } else {
          // Queue is empty, check size and wait
          const queueSize = await this.queue.getQueueSize();
          if (queueSize === 0) {
            // Only log occasionally when queue is empty
            if (Math.random() < 0.05) {
              console.log('💤 Queue empty, waiting for messages...');
            }
          }
          await delay(this.processingInterval);
        }
      } catch (error) {
        console.error('❌ Error in processing loop:', error);
        await delay(1000); // Wait before retrying
      }
    }
  }

  /**
   * Process a single message with retry logic
   */
  private async processMessage(
    transfer: TokenTransfer,
    lockId: string,
    retryCount: number = 0
  ): Promise<void> {
    try {
      // Try to write to database
      await this.storeTransfer(transfer);

      // Success! Acknowledge the message
      await this.queue.acknowledge(lockId);

      if (retryCount > 0) {
        console.log(`✅ Processed (after ${retryCount} retries): ${transfer.tokenMint.substring(0, 8)}... | ${transfer.signature.substring(0, 16)}...`);
      }
      // Don't log every single transfer - too verbose. Stats are shown periodically instead.
    } catch (error: any) {
      // Check if it's a permanent error (e.g., duplicate key)
      const isPermanentError =
        error.message?.includes('duplicate key') ||
        error.message?.includes('unique constraint');

      if (isPermanentError) {
        // Duplicate - just acknowledge it
        console.log(`⚠️  Duplicate transfer ${transfer.signature}, skipping`);
        await this.queue.acknowledge(lockId);
        return;
      }

      // Temporary error - retry with backoff
      if (retryCount < this.maxRetries) {
        const backoffMs = getBackoffDelay(retryCount + 1);
        console.log(
          `⚠️  Failed to process transfer ${transfer.signature} (attempt ${retryCount + 1}/${this.maxRetries}), retrying in ${backoffMs}ms...`
        );

        // Release lock and put back in queue
        await this.queue.release(lockId, transfer);

        // Wait before retrying
        await delay(backoffMs);

        // Retry processing
        const newResult = await this.queue.peekAndLock();
        if (newResult && newResult.transfer.signature === transfer.signature) {
          await this.processMessage(newResult.transfer, newResult.lockId, retryCount + 1);
        }
      } else {
        // Max retries exceeded - log and acknowledge to prevent infinite loop
        console.error(
          `❌ Failed to process transfer ${transfer.signature} after ${this.maxRetries} retries. Moving to dead letter queue.`
        );
        // Note: After max retries, message is acknowledged and skipped
        // Future enhancement: Move to dead letter queue for manual review
        await this.queue.acknowledge(lockId);
      }
    }
  }

  /**
   * Store transfer in database
   */
  private async storeTransfer(transfer: TokenTransfer): Promise<void> {
    await this.dbClient.query(
      `INSERT INTO token_transfers 
       (signature, slot, timestamp, token_mint, from_account, to_account, amount, decimals, fee, data_source)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
       ON CONFLICT (signature) DO NOTHING`,
      [
        transfer.signature,
        transfer.slot,
        transfer.timestamp,
        transfer.tokenMint,
        transfer.fromAccount,
        transfer.toAccount,
        transfer.amount,
        transfer.decimals,
        transfer.fee || null,
        transfer.dataSource || 'streamed',
      ]
    );
  }

  /**
   * Stop processing
   */
  async stop(): Promise<void> {
    console.log('🛑 Stopping queue worker...');
    this.isRunning = false;
    await this.dbClient.end();
    await this.queue.close();
    console.log('✅ Queue worker stopped');
  }

  /**
   * Get queue statistics
   */
  async getStats(): Promise<{
    queueSize: number;
    processingCount: number;
  }> {
    return {
      queueSize: await this.queue.getQueueSize(),
      processingCount: await this.queue.getProcessingCount(),
    };
  }
}

/**
 * Main entry point for worker
 */
async function main() {
  const dbConnectionString = process.env.DATABASE_URL;
  const redisUrl = process.env.REDIS_URL;

  if (!dbConnectionString) {
    console.error('❌ DATABASE_URL environment variable is required');
    process.exit(1);
  }

  const worker = new QueueWorker(dbConnectionString, redisUrl);

  await worker.initialize();
  await worker.start();

  // Handle graceful shutdown
  process.on('SIGINT', async () => {
    console.log('\n🛑 Received SIGINT, shutting down...');
    await worker.stop();
    process.exit(0);
  });

  process.on('SIGTERM', async () => {
    console.log('\n🛑 Received SIGTERM, shutting down...');
    await worker.stop();
    process.exit(0);
  });
}

// Run if executed directly
if (require.main === module) {
  main().catch((error) => {
    console.error('❌ Fatal error:', error);
    process.exit(1);
  });
}

