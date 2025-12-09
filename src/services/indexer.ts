import { Client } from 'pg';
import WebSocket from 'ws';
import axios from 'axios';
import { IndexerConfig, TokenTransfer } from '../types';
import {
  parseTimestamp,
  extractAmount,
  extractDecimals,
  extractAccounts,
  delay,
  isRateLimit,
  handleRateLimit,
} from '../utils';
import { MessageQueue } from '../queue/queue';

/**
 * Main Token Transfer Indexer Class
 *
 * This class handles:
 * 1. Real-time streaming of token transfers via Helius WebSockets
 * 2. Storing transfers in PostgreSQL database
 * 3. Checkpointing for failure recovery
 * 4. Error handling and retry logic
 */
export class TokenTransferIndexer {
  private dbClient: Client;
  private config: IndexerConfig;
  private lastProcessedSlot: number | null = null;
  private isStreaming: boolean = false;
  private eventCount: number = 0;
  private ws: WebSocket | null = null;
  private reconnectAttempts: number = 0;
  private maxReconnectAttempts: number = 10;
  private hasLoggedDebug: boolean = false;
  private queue: MessageQueue | null = null;
  private queueAvailable: boolean = false; // Track if queue is available
  private redisFailureCount: number = 0; // Track consecutive Redis failures
  private fallbackMode: boolean = false; // Track if we're in fallback mode
  private redisReconnectInterval: NodeJS.Timeout | null = null;

  constructor(config: IndexerConfig) {
    this.config = config;
    this.dbClient = new Client({
      connectionString: config.dbConnectionString,
      connectionTimeoutMillis: 5000, // 5 second connection timeout
      query_timeout: 5000, // 5 second query timeout
    });

    // Initialize queue if enabled
    if (config.useQueue) {
      this.initializeQueue();
    }
  }

  /**
   * Initialize queue with fallback detection
   */
  private async initializeQueue(): Promise<void> {
    try {
      this.queue = new MessageQueue(this.config.redisUrl);

      // Test connection
      try {
        const size = await Promise.race([
          this.queue.getQueueSize(),
          new Promise<number>((_, reject) =>
            setTimeout(() => reject(new Error('Redis timeout')), 2000)
          ),
        ]);

        this.queueAvailable = true;
        this.fallbackMode = false;
        this.redisFailureCount = 0;
        console.log(`✅ Message queue enabled - current queue size: ${size}`);

        // Start monitoring Redis connection
        this.startRedisMonitoring();
      } catch (error: any) {
        console.error('❌ Failed to connect to Redis:', error.message);
        this.handleRedisFailure();
      }
    } catch (error: any) {
      console.error('❌ Failed to initialize queue:', error.message);
      this.handleRedisFailure();
    }
  }

  /**
   * Handle Redis failure - switch to fallback mode (non-blocking)
   */
  private handleRedisFailure(): void {
    this.redisFailureCount++;
    this.queueAvailable = false;

    if (!this.fallbackMode) {
      this.fallbackMode = true;
      console.warn(
        '⚠️  Redis unavailable - switching to fallback mode (direct DB writes)'
      );
      console.warn(
        '💡 Data will be written directly to database until Redis recovers'
      );
      // Don't connect to DB here - let storeTransfer handle it to avoid blocking
    }

    // Schedule Redis reconnection attempt (non-blocking)
    this.scheduleRedisReconnect();
  }

  /**
   * Start monitoring Redis connection health
   */
  private startRedisMonitoring(): void {
    // Check Redis health every 30 seconds
    if (this.redisReconnectInterval) {
      clearInterval(this.redisReconnectInterval);
    }

    this.redisReconnectInterval = setInterval(async () => {
      if (this.queue && !this.queueAvailable) {
        try {
          await Promise.race([
            this.queue.getQueueSize(),
            new Promise<number>((_, reject) =>
              setTimeout(() => reject(new Error('Redis timeout')), 2000)
            ),
          ]);

          // Redis is back!
          if (this.fallbackMode) {
            console.log('✅ Redis recovered - switching back to queue mode');
            this.queueAvailable = true;
            this.fallbackMode = false;
            this.redisFailureCount = 0;

            // Optionally close DB connection if not needed
            // (Keep it open for checkpoint operations)
          }
        } catch (error) {
          // Redis still down, stay in fallback mode
          if (this.redisFailureCount % 10 === 0) {
            console.warn(
              `⚠️  Redis still unavailable (${this.redisFailureCount} failures) - staying in fallback mode`
            );
          }
        }
      }
    }, 30000); // Check every 30 seconds
  }

  /**
   * Schedule Redis reconnection attempt
   */
  private scheduleRedisReconnect(): void {
    // Exponential backoff: 5s, 10s, 20s, 30s (max)
    const delay = Math.min(
      5000 * Math.pow(2, Math.min(this.redisFailureCount - 1, 3)),
      30000
    );

    setTimeout(async () => {
      if (!this.queueAvailable && this.queue) {
        try {
          const size = await Promise.race([
            this.queue.getQueueSize(),
            new Promise<number>((_, reject) =>
              setTimeout(() => reject(new Error('Redis timeout')), 2000)
            ),
          ]);

          // Redis is back!
          console.log('✅ Redis reconnected - switching back to queue mode');
          this.queueAvailable = true;
          this.fallbackMode = false;
          this.redisFailureCount = 0;
        } catch (error) {
          // Still down, will retry again
          this.scheduleRedisReconnect();
        }
      }
    }, delay);
  }

  /**
   * Initialize the indexer
   * - Connect to database (for fallback mode or if queue disabled)
   * - Load last checkpoint
   */
  async initialize(): Promise<void> {
    try {
      // Always connect to DB (needed for fallback mode and checkpoints)
      if (!this.dbClient || (this.dbClient as any)._ending) {
        this.dbClient = new Client({
          connectionString: this.config.dbConnectionString,
          connectionTimeoutMillis: 5000, // 5 second connection timeout
          query_timeout: 5000, // 5 second query timeout
        });
      }

      if (
        !(this.dbClient as any)._connected &&
        !(this.dbClient as any)._connecting
      ) {
        const connectPromise = this.dbClient.connect();
        const timeoutPromise = new Promise<never>((_, reject) => {
          setTimeout(() => reject(new Error('DB connection timeout')), 5000);
        });

        await Promise.race([connectPromise, timeoutPromise]);
        console.log('✅ Connected to database');
      }

      if (this.config.useQueue && !this.fallbackMode) {
        console.log('✅ Using message queue - database available for fallback');
      }

      // Load checkpoint to resume from last known position
      console.log('   📥 Loading checkpoint...');
      this.lastProcessedSlot = await this.loadCheckpoint();

      if (this.lastProcessedSlot) {
        console.log(`📌 Resuming from slot: ${this.lastProcessedSlot}`);
      } else {
        console.log('📌 No checkpoint found, starting from latest');
      }
      console.log('✅ Initialization complete\n');
    } catch (error) {
      console.error('❌ Failed to initialize:', error);
      throw error;
    }
  }

  /**
   * Load the last processed slot from database
   */
  private async loadCheckpoint(): Promise<number | null> {
    try {
      // If using queue, we still need DB connection for checkpoints
      let client = this.dbClient;
      let needsConnection = false;

      if (this.config.useQueue) {
        // When using queue, dbClient exists but isn't connected
        needsConnection = true;
      } else {
        // When not using queue, check if connected
        needsConnection =
          !this.dbClient ||
          (this.dbClient as any)._ending ||
          (this.dbClient as any)._ending === undefined;
      }

      if (needsConnection) {
        client = new Client({
          connectionString: this.config.dbConnectionString,
        });
        await client.connect();
        console.log('   🔌 Connected to DB for checkpoint loading');
      }

      const result = await client.query(
        `SELECT slot FROM checkpoints 
         WHERE service = $1 
         ORDER BY timestamp DESC 
         LIMIT 1`,
        ['transfer_indexer']
      );

      // Close temporary connection if we created one
      if (needsConnection && client !== this.dbClient) {
        await client.end();
      }

      return result.rows.length > 0 ? result.rows[0].slot : null;
    } catch (error: any) {
      console.warn('⚠️  Could not load checkpoint:', error.message);
      return null;
    }
  }

  /**
   * Save checkpoint to database
   */
  private async saveCheckpoint(slot: number): Promise<void> {
    try {
      // If using queue, we still need DB connection for checkpoints
      let client = this.dbClient;
      let needsConnection = false;

      if (this.config.useQueue) {
        // When using queue, dbClient exists but isn't connected
        needsConnection = true;
      } else {
        // When not using queue, check if connected
        needsConnection = !this.dbClient || (this.dbClient as any)._ending;
      }

      if (needsConnection) {
        client = new Client({
          connectionString: this.config.dbConnectionString,
        });
        await client.connect();
      }

      await client.query(
        `INSERT INTO checkpoints (service, slot, timestamp)
         VALUES ($1, $2, $3)
         ON CONFLICT (service) 
         DO UPDATE SET slot = $2, timestamp = $3`,
        ['transfer_indexer', slot, new Date()]
      );

      // Close temporary connection if we created one
      if (needsConnection && client !== this.dbClient) {
        await client.end();
      }
    } catch (error: any) {
      console.error('❌ Failed to save checkpoint:', error.message);
    }
  }

  /**
   * Start streaming token transfers using Helius Enhanced WebSockets
   */
  async startStreaming(): Promise<void> {
    if (this.isStreaming) {
      console.warn('⚠️  Already streaming');
      return;
    }

    this.isStreaming = true;
    console.log('🚀 Starting token transfer stream...');

    // Note: Enhanced WebSockets may require premium Helius plan
    // Using polling approach as fallback for reliable operation
    console.log(
      '⚠️  Note: Using polling mode (Enhanced WebSockets may require premium plan)'
    );
    console.log(
      '💡 For real-time WebSocket streaming, check Helius Enhanced WebSockets documentation'
    );

    // Start polling instead of WebSocket
    // Note: Enhanced WebSockets may require premium Helius plan
    // Polling mode uses Enhanced Transactions API which is more reliable
    try {
      await this.startPolling();
    } catch (error: any) {
      console.error('❌ Failed to start polling:', error);
      console.error('   Stack:', error.stack);
      this.isStreaming = false;
      throw error;
    }
  }

  /**
   * Start polling for new transactions (fallback when WebSocket unavailable)
   */
  private async startPolling(): Promise<void> {
    console.log('🔄 Starting polling mode (checking every 10 seconds)...');
    console.log(
      `📌 Starting from slot: ${
        this.lastProcessedSlot || 'latest (will process recent transactions)'
      }\n`
    );

    const pollInterval = 10000; // 10 seconds
    let lastCheckedSlot = this.lastProcessedSlot || 0;
    let pollCount = 0;
    let lastPollTime = Date.now();

    const poll = async () => {
      if (!this.isStreaming) return;

      pollCount++;
      const pollStartTime = Date.now();
      const timeSinceLastPoll = Math.round(
        (pollStartTime - lastPollTime) / 1000
      );
      lastPollTime = pollStartTime;

      console.log(
        `\n🔄 Poll #${pollCount} (${timeSinceLastPoll}s since last poll)...`
      );

      try {
        // Get current slot
        const currentSlotResponse = await axios.post(
          `https://mainnet.helius-rpc.com/?api-key=${this.config.heliusApiKey}`,
          {
            jsonrpc: '2.0',
            id: 1,
            method: 'getSlot',
          },
          { timeout: 5000 }
        );

        const currentSlot = currentSlotResponse.data.result;
        console.log(
          `   📊 Current slot: ${currentSlot}, Last processed: ${
            lastCheckedSlot || 'none'
          }`
        );

        let totalTransactionsFound = 0;
        let totalTransfersStored = 0;

        // For each token, check for new transactions
        for (const tokenMint of this.config.majorTokenMints) {
          try {
            console.log(`   🔍 Checking ${tokenMint.substring(0, 8)}...`);

            // Use Helius RPC endpoint with Enhanced Transactions API
            const response = await axios.get(
              `https://api-mainnet.helius-rpc.com/v0/addresses/${tokenMint}/transactions`,
              {
                params: {
                  'api-key': this.config.heliusApiKey,
                  type: 'TRANSFER',
                  limit: 100,
                },
                timeout: 10000,
              }
            );

            // Handle different response formats
            let transactions = response.data || [];

            // Check if response is wrapped in an object
            if (transactions && !Array.isArray(transactions)) {
              transactions =
                transactions.transactions || transactions.items || [];
            }

            totalTransactionsFound += transactions.length;
            console.log(
              `      📄 Found ${transactions.length} transactions from API`
            );

            // Log API response structure on first run for verification
            if (
              this.eventCount === 0 &&
              !this.hasLoggedDebug &&
              transactions.length > 0
            ) {
              const sampleTx = transactions[0];
              console.log(
                `      ✅ API Response format confirmed - sample slot: ${
                  sampleTx.slot
                }, transfers: ${sampleTx.tokenTransfers?.length || 0}`
              );
              this.hasLoggedDebug = true;
            }

            let processedCount = 0;
            let skippedCount = 0;

            for (const tx of transactions) {
              // Process transactions that are newer than our last checkpoint
              // If lastCheckedSlot is 0, process all recent transactions (first run)
              const shouldProcess =
                !lastCheckedSlot || (tx.slot && tx.slot > lastCheckedSlot);

              if (shouldProcess) {
                const transfersInTx = await this.processTransactionFromAPI(tx);
                totalTransfersStored += transfersInTx;
                processedCount++;
                if (tx.slot) {
                  lastCheckedSlot = Math.max(lastCheckedSlot, tx.slot);
                }
              } else {
                skippedCount++;
              }
            }

            if (processedCount > 0) {
              console.log(
                this.fallbackMode || !this.queueAvailable
                  ? `      ✅ Processed ${processedCount} transactions, written ${totalTransfersStored} transfers to DB (fallback mode)`
                  : `      ✅ Processed ${processedCount} transactions, enqueued ${totalTransfersStored} transfers`
              );
            } else if (skippedCount > 0) {
              console.log(
                `      ⏭️  Skipped ${skippedCount} transactions (already processed or older than checkpoint)`
              );
            }
          } catch (error: any) {
            if (isRateLimit(error)) {
              console.log(`      ⏳ Rate limited, waiting...`);
              await handleRateLimit(delay);
            } else {
              console.error(`      ❌ Error: ${error.message}`);
            }
          }
        }

        // Always show summary
        const queueSize = this.queue ? await this.queue.getQueueSize() : 0;
        console.log(`\n📊 Poll #${pollCount} Summary:`);
        console.log(`   Current slot: ${currentSlot}`);
        console.log(`   Last processed slot: ${lastCheckedSlot}`);
        console.log(`   Transactions found: ${totalTransactionsFound}`);
        if (this.fallbackMode || !this.queueAvailable) {
          console.log(
            `   Transfers written to DB: ${totalTransfersStored} (fallback mode)`
          );
        } else {
          console.log(`   Transfers enqueued: ${totalTransfersStored}`);
        }
        if (this.queue) {
          console.log(`   Queue size: ${queueSize} messages`);
        }
        console.log(`   Next poll in ${pollInterval / 1000} seconds...\n`);

        // Save checkpoint
        if (currentSlot > lastCheckedSlot) {
          await this.saveCheckpoint(currentSlot);
        }
      } catch (error: any) {
        console.error(`❌ Polling error: ${error.message}`);
        console.error(`   Stack: ${error.stack?.split('\n')[0]}`);
      }

      // Schedule next poll
      if (this.isStreaming) {
        setTimeout(poll, pollInterval);
      }
    };

    // Start polling immediately
    console.log('⏳ Starting first poll in 2 seconds...\n');
    setTimeout(poll, 2000);
  }

  /**
   * Process transaction from Enhanced Transactions API
   * Returns the number of transfers processed
   */
  private async processTransactionFromAPI(transaction: any): Promise<number> {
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
        console.warn(
          `⚠️  Skipping transaction ${transaction.signature}: missing timestamp`
        );
        return 0;
      }

      for (const transfer of transaction.tokenTransfers) {
        if (!this.config.majorTokenMints.includes(transfer.mint)) {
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

        await this.storeTransfer(transferData);
        this.eventCount++;
        transferCount++;

        if (this.eventCount % this.config.checkpointInterval === 0) {
          await this.saveCheckpoint(transferData.slot);
          console.log(
            `💾 Checkpoint saved at slot ${transferData.slot} (${this.eventCount} events processed)`
          );
        }
      }
    } catch (error) {
      console.error('❌ Error processing transaction:', error);
    }
    return transferCount;
  }

  /**
   * Process a transaction from the stream
   */
  private async processTransaction(transaction: any): Promise<void> {
    try {
      const transfers = this.extractTokenTransfers(transaction);

      for (const transfer of transfers) {
        if (!this.config.majorTokenMints.includes(transfer.tokenMint)) {
          continue;
        }

        await this.storeTransfer(transfer);
        this.eventCount++;

        if (this.eventCount % this.config.checkpointInterval === 0) {
          await this.saveCheckpoint(transfer.slot);
          console.log(
            `💾 Checkpoint saved at slot ${transfer.slot} (${this.eventCount} events processed)`
          );
        }
      }
    } catch (error) {
      console.error('❌ Error processing transaction:', error);
    }
  }

  /**
   * Extract token transfer data from a Solana transaction
   */
  private extractTokenTransfers(transaction: any): TokenTransfer[] {
    const transfers: TokenTransfer[] = [];

    try {
      const meta = transaction.transaction?.meta;
      const blockTime = transaction.blockTime;
      const slot = transaction.slot;
      const signature = transaction.transaction?.signatures?.[0];

      if (!meta || !signature || !blockTime || !slot) {
        return transfers;
      }

      // Extract transfers from token balance changes
      if (meta.preTokenBalances && meta.postTokenBalances) {
        const balanceMap = new Map<string, any>();

        // Map pre balances
        meta.preTokenBalances.forEach((pre: any) => {
          const key = `${pre.owner}-${pre.mint}`;
          balanceMap.set(key, {
            owner: pre.owner,
            mint: pre.mint,
            preAmount: parseFloat(pre.uiTokenAmount?.uiAmountString || '0'),
            decimals: pre.uiTokenAmount?.decimals || 0,
          });
        });

        // Compare with post balances
        meta.postTokenBalances.forEach((post: any) => {
          const key = `${post.owner}-${post.mint}`;
          const existing = balanceMap.get(key);

          if (existing) {
            const postAmount = parseFloat(
              post.uiTokenAmount?.uiAmountString || '0'
            );
            const amountDiff = postAmount - existing.preAmount;

            if (Math.abs(amountDiff) > 0.000001) {
              // Avoid floating point issues
              // Find corresponding transfer (from another account)
              for (const [otherKey, other] of balanceMap.entries()) {
                if (other.mint === post.mint && other.owner !== post.owner) {
                  const otherPost = meta.postTokenBalances.find(
                    (p: any) => p.owner === other.owner && p.mint === post.mint
                  );

                  if (otherPost) {
                    const otherAmount = parseFloat(
                      otherPost.uiTokenAmount?.uiAmountString || '0'
                    );
                    const otherDiff = otherAmount - other.preAmount;

                    if (Math.abs(otherDiff + amountDiff) < 0.000001) {
                      transfers.push({
                        signature,
                        slot,
                        timestamp: new Date(blockTime * 1000),
                        tokenMint: post.mint,
                        fromAccount: amountDiff < 0 ? post.owner : other.owner,
                        toAccount: amountDiff > 0 ? post.owner : other.owner,
                        amount: Math.abs(amountDiff).toString(),
                        decimals: post.uiTokenAmount?.decimals || 0,
                        fee: meta.fee || undefined,
                      });
                      break;
                    }
                  }
                }
              }
            }
          }
        });
      }
    } catch (error) {
      console.error('❌ Error extracting transfers:', error);
    }

    return transfers;
  }

  /**
   * Store a token transfer (queue with automatic fallback to DB)
   */
  private async storeTransfer(transfer: TokenTransfer): Promise<void> {
    // Try queue first if available
    if (this.queue && this.queueAvailable && !this.fallbackMode) {
      try {
        // Use Promise.race with timeout to prevent hanging
        const timeoutPromise = new Promise<never>((_, reject) => {
          setTimeout(() => reject(new Error('Redis timeout')), 2000);
        });

        await Promise.race([this.queue.enqueue(transfer), timeoutPromise]);
        // Successfully enqueued
        return;
      } catch (error: any) {
        // Queue failed or timed out - switch to fallback (non-blocking)
        if (!this.fallbackMode) {
          this.handleRedisFailure(); // Don't await - non-blocking
        }
        // Fall through to direct DB write
      }
    }

    // Fallback: Direct DB write (queue unavailable or disabled)
    try {
      // Ensure DB connection with timeout
      if (!this.dbClient || (this.dbClient as any)._ending) {
        this.dbClient = new Client({
          connectionString: this.config.dbConnectionString,
          connectionTimeoutMillis: 5000, // 5 second connection timeout
          query_timeout: 5000, // 5 second query timeout
        });
      }

      // Check connection state and connect if needed (with timeout)
      const isConnected = (this.dbClient as any)._connected;
      const isConnecting = (this.dbClient as any)._connecting;

      if (!isConnected && !isConnecting) {
        const connectPromise = this.dbClient.connect();
        const timeoutPromise = new Promise<never>((_, reject) => {
          setTimeout(() => reject(new Error('DB connection timeout')), 5000);
        });

        try {
          await Promise.race([connectPromise, timeoutPromise]);
        } catch (error: any) {
          // If connection fails, mark client as ended and try to recreate on next attempt
          console.error('❌ DB connection failed:', error.message);
          try {
            await this.dbClient.end().catch(() => {});
          } catch {
            // Ignore errors when ending failed connection
          }
          // Recreate client for next attempt
          this.dbClient = new Client({
            connectionString: this.config.dbConnectionString,
            connectionTimeoutMillis: 5000,
            query_timeout: 5000,
          });
          // Don't throw - skip this transfer and continue polling
          return;
        }
      }

      // Execute query with timeout
      const queryPromise = this.dbClient.query(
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

      const queryTimeoutPromise = new Promise<never>((_, reject) => {
        setTimeout(() => reject(new Error('DB query timeout')), 5000);
      });

      await Promise.race([queryPromise, queryTimeoutPromise]);
    } catch (error: any) {
      // Log error but don't throw - allow polling to continue
      if (error.message?.includes('timeout')) {
        console.error(
          `⚠️  DB operation timeout for transfer ${transfer.signature.substring(
            0,
            16
          )}... - reconnecting`
        );
        // Connection might be dead, recreate it
        try {
          await this.dbClient.end().catch(() => {});
        } catch {
          // Ignore
        }
        this.dbClient = new Client({
          connectionString: this.config.dbConnectionString,
          connectionTimeoutMillis: 5000,
          query_timeout: 5000,
        });
      } else if (
        error.message?.includes('duplicate key') ||
        error.message?.includes('unique constraint')
      ) {
        // Silently ignore duplicates
      } else if (
        error.message?.includes('Connection terminated') ||
        error.message?.includes('ECONNREFUSED')
      ) {
        console.error(
          `⚠️  DB connection lost for transfer ${transfer.signature.substring(
            0,
            16
          )}... - reconnecting`
        );
        // Connection is dead, recreate it
        try {
          await this.dbClient.end().catch(() => {});
        } catch {
          // Ignore
        }
        this.dbClient = new Client({
          connectionString: this.config.dbConnectionString,
          connectionTimeoutMillis: 5000,
          query_timeout: 5000,
        });
      } else {
        console.error(
          `❌ Failed to store transfer ${transfer.signature.substring(
            0,
            16
          )}...: ${error.message}`
        );
      }
      // Don't throw - allow polling to continue even if one transfer fails
    }
  }

  /**
   * Graceful shutdown
   */
  async shutdown(): Promise<void> {
    console.log('🛑 Shutting down indexer...');
    this.isStreaming = false;

    if (this.redisReconnectInterval) {
      clearInterval(this.redisReconnectInterval);
    }

    if (this.ws) {
      this.ws.close();
    }
    if (this.dbClient) {
      await this.dbClient.end();
    }
    if (this.queue) {
      await this.queue.close();
    }
    console.log('✅ Shutdown complete');
  }
}
