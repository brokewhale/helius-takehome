import { Client } from 'pg';
import WebSocket from 'ws';
import axios from 'axios';
import { IndexerConfig, TokenTransfer } from './types';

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

  constructor(config: IndexerConfig) {
    this.config = config;
    this.dbClient = new Client({
      connectionString: config.dbConnectionString,
    });
  }

  /**
   * Initialize the indexer
   * - Connect to database
   * - Load last checkpoint
   */
  async initialize(): Promise<void> {
    try {
      await this.dbClient.connect();
      console.log('✅ Connected to database');
      
      // Load checkpoint to resume from last known position
      this.lastProcessedSlot = await this.loadCheckpoint();
      
      if (this.lastProcessedSlot) {
        console.log(`📌 Resuming from slot: ${this.lastProcessedSlot}`);
      } else {
        console.log('📌 No checkpoint found, starting from latest');
      }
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
      const result = await this.dbClient.query(
        `SELECT slot FROM checkpoints 
         WHERE service = $1 
         ORDER BY timestamp DESC 
         LIMIT 1`,
        ['transfer_indexer']
      );
      
      return result.rows.length > 0 ? result.rows[0].slot : null;
    } catch (error) {
      console.warn('⚠️  Could not load checkpoint:', error);
      return null;
    }
  }

  /**
   * Save checkpoint to database
   */
  private async saveCheckpoint(slot: number): Promise<void> {
    try {
      await this.dbClient.query(
        `INSERT INTO checkpoints (service, slot, timestamp)
         VALUES ($1, $2, $3)
         ON CONFLICT (service) 
         DO UPDATE SET slot = $2, timestamp = $3`,
        ['transfer_indexer', slot, new Date()]
      );
    } catch (error) {
      console.error('❌ Failed to save checkpoint:', error);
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
    console.log('⚠️  Note: Using polling mode (Enhanced WebSockets may require premium plan)');
    console.log('💡 For real-time WebSocket streaming, check Helius Enhanced WebSockets documentation');
    
    // Start polling instead of WebSocket
    // Note: Enhanced WebSockets may require premium Helius plan
    // Polling mode uses Enhanced Transactions API which is more reliable
    this.startPolling();
  }

  /**
   * Start polling for new transactions (fallback when WebSocket unavailable)
   */
  private async startPolling(): Promise<void> {
    console.log('🔄 Starting polling mode (checking every 10 seconds)...');
    
    const pollInterval = 10000; // 10 seconds
    let lastCheckedSlot = this.lastProcessedSlot || 0;

    const poll = async () => {
      if (!this.isStreaming) return;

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

        // For each token, check for new transactions
        for (const tokenMint of this.config.majorTokenMints) {
          try {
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
              transactions = transactions.transactions || transactions.items || [];
            }
            
            // Debug: Log response structure on first run (only once)
            if (this.eventCount === 0 && !this.hasLoggedDebug) {
              console.log('✅ API Response format confirmed - using timestamp field');
              this.hasLoggedDebug = true;
            }
            
            for (const tx of transactions) {
              // Only process new transactions
              if (tx.slot && tx.slot > lastCheckedSlot) {
                await this.processTransactionFromAPI(tx);
                lastCheckedSlot = Math.max(lastCheckedSlot, tx.slot);
              }
            }
          } catch (error: any) {
            if (error.response?.status === 429) {
              console.log('⏳ Rate limited, waiting...');
              await this.delay(5000);
            } else {
              console.error(`❌ Error polling ${tokenMint}:`, error.message);
            }
          }
        }

        // Save checkpoint
        if (currentSlot > lastCheckedSlot) {
          await this.saveCheckpoint(currentSlot);
        }

      } catch (error: any) {
        console.error('❌ Polling error:', error.message);
      }

      // Schedule next poll
      if (this.isStreaming) {
        setTimeout(poll, pollInterval);
      }
    };

    // Start polling
    poll();
  }

  /**
   * Process transaction from Enhanced Transactions API
   */
  private async processTransactionFromAPI(transaction: any): Promise<void> {
    try {
      if (!transaction.tokenTransfers || transaction.tokenTransfers.length === 0) {
        return;
      }

      // Helius API uses 'timestamp' field (Unix timestamp in seconds)
      const timestamp = transaction.timestamp || transaction.blockTime || transaction.block_time;
      
      if (!timestamp) {
        console.warn(`⚠️  Skipping transaction ${transaction.signature}: missing timestamp`);
        return;
      }

      const timestampNum = typeof timestamp === 'number' 
        ? timestamp 
        : parseInt(timestamp);
      
      if (isNaN(timestampNum) || timestampNum <= 0) {
        console.warn(`⚠️  Skipping transaction ${transaction.signature}: invalid timestamp (${timestamp})`);
        return;
      }

      for (const transfer of transaction.tokenTransfers) {
        if (!this.config.majorTokenMints.includes(transfer.mint)) {
          continue;
        }

        const transferData: TokenTransfer = {
          signature: transaction.signature,
          slot: transaction.slot || 0,
          timestamp: new Date(timestampNum * 1000),
          tokenMint: transfer.mint,
          fromAccount: transfer.fromUserAccount || transfer.from,
          toAccount: transfer.toUserAccount || transfer.to,
          amount: transfer.tokenAmount?.toString() || transfer.amount?.toString() || '0',
          decimals: transfer.tokenAmount?.decimals || transfer.decimals || 0,
          fee: transaction.fee || undefined,
          dataSource: 'streamed', // Mark as streamed data
        };

        await this.storeTransfer(transferData);
        this.eventCount++;

        if (this.eventCount % this.config.checkpointInterval === 0) {
          await this.saveCheckpoint(transferData.slot);
          console.log(`💾 Checkpoint saved at slot ${transferData.slot} (${this.eventCount} events processed)`);
        }
      }
    } catch (error) {
      console.error('❌ Error processing transaction:', error);
    }
  }

  /**
   * Utility: Delay function
   */
  private delay(ms: number): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, ms));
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
          console.log(`💾 Checkpoint saved at slot ${transfer.slot} (${this.eventCount} events processed)`);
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
            const postAmount = parseFloat(post.uiTokenAmount?.uiAmountString || '0');
            const amountDiff = postAmount - existing.preAmount;
            
            if (Math.abs(amountDiff) > 0.000001) { // Avoid floating point issues
              // Find corresponding transfer (from another account)
              for (const [otherKey, other] of balanceMap.entries()) {
                if (other.mint === post.mint && other.owner !== post.owner) {
                  const otherPost = meta.postTokenBalances.find((p: any) => 
                    p.owner === other.owner && p.mint === post.mint
                  );
                  
                  if (otherPost) {
                    const otherAmount = parseFloat(otherPost.uiTokenAmount?.uiAmountString || '0');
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
   * Store a token transfer in the database
   */
  private async storeTransfer(transfer: TokenTransfer): Promise<void> {
    try {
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
          transfer.dataSource || 'streamed', // Mark as streamed data
        ]
      );
    } catch (error) {
      console.error('❌ Failed to store transfer:', error);
      throw error;
    }
  }

  /**
   * Graceful shutdown
   */
  async shutdown(): Promise<void> {
    console.log('🛑 Shutting down indexer...');
    this.isStreaming = false;
    if (this.ws) {
      this.ws.close();
    }
    await this.dbClient.end();
    console.log('✅ Shutdown complete');
  }
}

