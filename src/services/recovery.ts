import { Client } from 'pg';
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

/**
 * Recovery Service
 * 
 * Handles recovery after failures by identifying missing data gaps
 * and fetching missing transactions from Helius.
 */
export class RecoveryService {
  private dbClient: Client;
  private heliusApiKey: string;
  private baseUrl = 'https://api-mainnet.helius-rpc.com/v0';
  private majorTokenMints: string[];

  constructor(
    dbConnectionString: string,
    heliusApiKey: string,
    majorTokenMints: string[] = []
  ) {
    this.dbClient = new Client({
      connectionString: dbConnectionString,
    });
    this.heliusApiKey = heliusApiKey;
    this.majorTokenMints = majorTokenMints;
  }

  /**
   * Recover missing data between last checkpoint and current time
   */
  async recoverFromFailure(): Promise<void> {
    await this.dbClient.connect();

    try {
      const checkpoint = await this.getLastCheckpoint();
      if (!checkpoint) {
        console.log('⚠️  No checkpoint found, cannot recover');
        return;
      }

      console.log(`🔄 Recovering from slot ${checkpoint.slot} (${checkpoint.timestamp.toISOString()})`);

      const currentSlot = await this.getCurrentSlot();
      console.log(`📊 Current slot: ${currentSlot}`);

      if (checkpoint.slot >= currentSlot) {
        console.log('✅ No recovery needed, already up to date');
        return;
      }

      const gapSlots = currentSlot - checkpoint.slot;
      console.log(`📈 Gap detected: ${gapSlots} slots`);

      // Calculate time range for recovery (from checkpoint time to now)
      const startDate = checkpoint.timestamp;
      const endDate = new Date();

      console.log(
        `📅 Recovering transactions from ${startDate.toISOString()} to ${endDate.toISOString()}`
      );

      if (this.majorTokenMints.length === 0) {
        console.log('⚠️  No token mints configured, skipping recovery');
        return;
      }

      let totalRecovered = 0;
      for (const tokenMint of this.majorTokenMints) {
        console.log(`\n🪙 Recovering transfers for: ${tokenMint.substring(0, 8)}...`);
        const count = await this.recoverTokenTransfers(tokenMint, startDate, endDate);
        totalRecovered += count;
        await delay(1000); // Rate limiting
      }

      console.log(`\n✅ Recovery completed: ${totalRecovered} transfers recovered`);

    } catch (error) {
      console.error('❌ Recovery failed:', error);
      throw error;
    } finally {
      await this.dbClient.end();
    }
  }

  /**
   * Recover token transfers for a specific mint in the time range
   */
  private async recoverTokenTransfers(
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
        const transactions = await this.fetchTransactions(tokenMint, before);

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
        const transfers = await this.processTransactions(filtered, tokenMint);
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
        console.error(`  ❌ Error recovering ${tokenMint}:`, error.message);
        hasMore = false;
      }
    }

    return totalTransfers;
  }

  /**
   * Process transactions and extract token transfers
   */
  private async processTransactions(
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
        if (!this.majorTokenMints.includes(transfer.mint)) continue;

        await this.storeTransfer(tx, transfer);
        count++;
      }
    }

    return count;
  }

  /**
   * Store token transfer
   */
  private async storeTransfer(transaction: any, transfer: any): Promise<void> {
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

      await this.dbClient.query(
        `INSERT INTO token_transfers 
         (signature, slot, timestamp, token_mint, from_account, to_account, amount, decimals, fee, data_source)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
         ON CONFLICT (signature) DO NOTHING`,
        [
          transferData.signature,
          transferData.slot,
          transferData.timestamp,
          transferData.tokenMint,
          transferData.fromAccount,
          transferData.toAccount,
          transferData.amount,
          transferData.decimals,
          transferData.fee || null,
          transferData.dataSource,
        ]
      );
    } catch (error) {
      // Silently ignore - likely duplicate
    }
  }

  /**
   * Fetch transactions from Helius API
   */
  private async fetchTransactions(
    address: string,
    before?: string
  ): Promise<any[]> {
    const url = `${this.baseUrl}/addresses/${address}/transactions`;
    const params: any = {
      'api-key': this.heliusApiKey,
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
          `API error: ${error.response?.status} - ${errorMessage || error.response?.statusText}`
        );
      }
      throw error;
    }
  }

  /**
   * Get last checkpoint from database
   */
  private async getLastCheckpoint(): Promise<{ slot: number; timestamp: Date } | null> {
    const result = await this.dbClient.query(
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
  private async getCurrentSlot(): Promise<number> {
    try {
      const response = await axios.post(
        `https://mainnet.helius-rpc.com/?api-key=${this.heliusApiKey}`,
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
      console.error('❌ Failed to get current slot:', error);
      throw error;
    }
  }
}

