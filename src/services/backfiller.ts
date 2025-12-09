import { Client } from 'pg';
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

/**
 * Historical Data Backfiller
 *
 * Handles backfilling the last 30 days of token transfer data
 * using Helius Enhanced Transactions API.
 *
 * Supports two approaches:
 * 1. Account-specific backfilling (--backfill-account)
 * 2. Mint-centric approach (default) - fetches token accounts for each mint
 */
export class HistoricalBackfiller {
  private dbClient: Client;
  private heliusApiKey: string;
  private majorTokenMints: string[];
  private baseUrl = 'https://api-mainnet.helius-rpc.com/v0';
  private rpcUrl = 'https://mainnet.helius-rpc.com';
  private useGetTransactionsForAddress: boolean = false; // Tracks if we've successfully used this method

  constructor(
    dbConnectionString: string,
    heliusApiKey: string,
    majorTokenMints: string[]
  ) {
    this.dbClient = new Client({
      connectionString: dbConnectionString,
    });
    this.heliusApiKey = heliusApiKey;
    this.majorTokenMints = majorTokenMints;
  }

  /**
   * Initialize database connection
   */
  async initialize(): Promise<void> {
    await this.dbClient.connect();
    console.log('✅ Database connected for backfilling');
  }

  /**
   * Main backfill function - Mint-centric approach
   */
  async backfillLast30Days(): Promise<void> {
    const { start: startDate, end: endDate } = createDateRange(30);

    console.log(
      `📅 Backfilling from ${startDate.toISOString()} to ${endDate.toISOString()}`
    );
    console.log('🔄 Using mint-centric approach:\n');

    for (const tokenMint of this.majorTokenMints) {
      console.log(`\n🪙 Processing token mint: ${tokenMint}`);
      await this.backfillTokenMintCentric(tokenMint, startDate, endDate);
      await delay(1000);
    }

    console.log('\n✅ Backfill completed!');
  }

  /**
   * Backfill for a specific account address
   */
  async backfillAccount(
    accountAddress: string,
    days: number = 30
  ): Promise<void> {
    const { start: startDate, end: endDate } = createDateRange(days);

    console.log(`📅 Backfilling account ${accountAddress}`);
    console.log(
      `📅 Date range: ${startDate.toISOString()} to ${endDate.toISOString()}\n`
    );

    const totalTransfers = await this.backfillAccountTransactions(
      accountAddress,
      startDate,
      endDate
    );

    console.log(
      `\n✅ Backfill completed: ${totalTransfers} token transfers stored (marked as 'backfilled')`
    );
  }

  /**
   * Mint-centric approach: Backfill transfers for a specific token mint
   *
   * Strategy:
   * 1. Try to fetch token accounts (works for smaller tokens)
   * 2. If that fails (too many accounts for major tokens), fall back to querying mint address directly
   * 3. Extract tokenTransfers matching the mint
   */
  private async backfillTokenMintCentric(
    tokenMint: string,
    startDate: Date,
    endDate: Date
  ): Promise<void> {
    console.log(
      `  📋 Attempting to fetch token accounts for mint ${tokenMint.substring(
        0,
        8
      )}...`
    );

    // Step 1: Try to get token accounts for this mint
    const tokenAccounts = await this.getTokenAccountsForMint(tokenMint);

    // If we got token accounts, use account-centric approach
    if (tokenAccounts.length > 0) {
      console.log(`  ✅ Found ${tokenAccounts.length} token accounts`);
      const topAccounts = tokenAccounts.slice(0, 100); // Process top 100 accounts
      console.log(`  📊 Processing top ${topAccounts.length} accounts\n`);

      let totalTransfers = 0;
      for (let i = 0; i < topAccounts.length; i++) {
        const account = topAccounts[i];
        console.log(
          `  📁 Account ${i + 1}/${topAccounts.length}: ${account.substring(
            0,
            8
          )}...`
        );

        try {
          const transfers = await this.backfillAccountTransactions(
            account,
            startDate,
            endDate,
            tokenMint
          );
          totalTransfers += transfers;
          await delay(200); // Rate limiting
        } catch (error: any) {
          console.error(
            `  ❌ Error processing account ${account}:`,
            error.message
          );
          continue;
        }
      }

      console.log(
        `  ✅ Completed: ${totalTransfers} transfers processed for mint`
      );
      return;
    }

    // Fallback: Query mint address directly (for major tokens with too many accounts)
    console.log(
      `  ⚠️  Too many token accounts for this mint (or fetch failed)`
    );
    console.log(`  🔄 Falling back to querying mint address directly...`);
    await this.backfillTokenDirect(tokenMint, startDate, endDate);
  }

  /**
   * Direct mint backfill: Query mint address for transactions
   * Used as fallback when token accounts can't be fetched
   */
  private async backfillTokenDirect(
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
        const transactions = await this.fetchTransactions(tokenMint, before);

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

        console.log(
          `    📄 Page ${page + 1}: Got ${transactions.length} transactions, ${
            filteredTransactions.length
          } in date range`
        );

        // Process each transaction (filter by specific mint)
        const transfers = await this.processTransactions(
          filteredTransactions,
          tokenMint
        );
        totalTransfers += transfers;

        // Update pagination cursor
        const { before: newBefore, shouldStop } = updatePagination(
          transactions,
          startDate
        );
        before = newBefore;

        if (shouldStop) {
          if (newBefore) {
            console.log(
              `  ✅ Reached start date (${startDate.toISOString()}), stopping backfill`
            );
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
        console.error(`  ❌ Error fetching transactions:`, error);
        hasMore = false;
      }
    }

    console.log(
      `  ✅ Completed: ${totalTransfers} transfers processed for mint (direct query)`
    );
  }

  /**
   * Get token accounts for a specific mint
   * Uses getProgramAccounts with proper token account structure
   */
  private async getTokenAccountsForMint(mint: string): Promise<string[]> {
    try {
      // Use Solana RPC to get token accounts by mint
      // Token account structure: mint (32 bytes) starts at offset 0
      const response = await axios.post(
        `${this.rpcUrl}/?api-key=${this.heliusApiKey}`,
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
      console.error(`  ❌ Error fetching token accounts:`, error.message);
      console.log(`  💡 Falling back to alternative method...`);
      // Fallback: try using Helius Token API if available
      return await this.getTokenAccountsFallback(mint);
    }
  }

  /**
   * Fallback method to get token accounts
   * Returns empty array to trigger direct mint query fallback
   */
  private async getTokenAccountsFallback(mint: string): Promise<string[]> {
    // Return empty to trigger fallback to direct mint query
    return [];
  }

  /**
   * Backfill transactions for a specific account
   *
   * Automatically tries getTransactionsForAddress RPC first (paid plan feature).
   * If it fails after retries, automatically falls back to Enhanced Transactions API (free plan).
   *
   * Steps:
   * 1. Try getTransactionsForAddress RPC (with retries)
   * 2. If that fails, fall back to Enhanced Transactions API
   * 3. Extract tokenTransfers and write to database
   */
  private async backfillAccountTransactions(
    accountAddress: string,
    startDate: Date,
    endDate: Date,
    filterMint?: string // Optional: only process transfers for this mint
  ): Promise<number> {
    // Try getTransactionsForAddress first (with retries)
    const maxRetries = 3;
    let retryCount = 0;

    while (retryCount < maxRetries) {
      try {
        return await this.backfillAccountWithGetTransactionsForAddress(
          accountAddress,
          startDate,
          endDate,
          filterMint
        );
      } catch (error: any) {
        retryCount++;

        if (isPermanentError(error) || retryCount >= maxRetries) {
          console.log(
            `  ⚠️  getTransactionsForAddress not available or failed after ${retryCount} attempts`
          );
          console.log(
            `  🔄 Falling back to Enhanced Transactions API (free plan compatible)...`
          );
          break;
        }

        // Temporary error - retry with exponential backoff
        const backoffMs = getBackoffDelay(retryCount);
        console.log(
          `  ⚠️  Error (attempt ${retryCount}/${maxRetries}): ${error.message}`
        );
        console.log(`  ⏳ Retrying in ${backoffMs}ms...`);
        await delay(backoffMs);
      }
    }

    // Fall back to Enhanced Transactions API
    return await this.backfillAccountWithEnhancedAPI(
      accountAddress,
      startDate,
      endDate,
      filterMint
    );
  }

  /**
   * Backfill using getTransactionsForAddress RPC method (requires paid plan)
   * See: https://www.helius.dev/docs/rpc/gettransactionsforaddress
   *
   * This method will throw an error if the endpoint is not available,
   * which triggers automatic fallback to Enhanced Transactions API.
   */
  private async backfillAccountWithGetTransactionsForAddress(
    accountAddress: string,
    startDate: Date,
    endDate: Date,
    filterMint?: string
  ): Promise<number> {
    let paginationToken: string | undefined = undefined;
    let totalTransfers = 0;
    let hasMore = true;
    let page = 0;

    if (!this.useGetTransactionsForAddress) {
      console.log(
        '  🔷 Trying getTransactionsForAddress RPC (paid plan feature)...'
      );
      this.useGetTransactionsForAddress = true; // Mark that we're trying this method
    }

    while (hasMore && page < 100) {
      try {
        const params: any = {
          transactionDetails: 'full',
          sortOrder: 'desc', // Newest first
          limit: 100, // Max 100 for full transaction details
          filters: {
            blockTime: {
              gte: Math.floor(startDate.getTime() / 1000),
              lte: Math.floor(endDate.getTime() / 1000),
            },
            status: 'succeeded', // Only successful transactions
          },
          encoding: 'jsonParsed',
          maxSupportedTransactionVersion: 0,
        };

        if (paginationToken) {
          params.paginationToken = paginationToken;
        }

        const response = await axios.post(
          `${this.rpcUrl}/?api-key=${this.heliusApiKey}`,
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
          // Throw error to trigger fallback
          throw new Error(`RPC error: ${response.data.error.message}`);
        }

        const result = response.data.result;
        const transactions = result.data || [];
        paginationToken = result.paginationToken;

        if (transactions.length === 0) {
          hasMore = false;
          break;
        }

        console.log(`    📄 Got ${transactions.length} transactions`);

        // Process transactions
        const transfers = await this.processTransactions(
          transactions,
          filterMint
        );
        totalTransfers += transfers;

        // Check if we have more pages
        if (!paginationToken) {
          hasMore = false;
        }

        page++;
        await delay(200); // Rate limiting (100 credits per request)
      } catch (error: any) {
        if (isRateLimit(error)) {
          await handleRateLimit(delay);
          continue;
        }
        if (isPermanentError(error)) {
          throw error; // Re-throw to trigger fallback
        }
        console.error(`  ❌ Error:`, error.message);
        hasMore = false;
      }
    }

    return totalTransfers;
  }

  /**
   * Backfill using Enhanced Transactions API (free plan compatible)
   */
  private async backfillAccountWithEnhancedAPI(
    accountAddress: string,
    startDate: Date,
    endDate: Date,
    filterMint?: string
  ): Promise<number> {
    let before: string | undefined = undefined;
    let totalTransfers = 0;
    let hasMore = true;
    let page = 0;

    console.log('  🔷 Using Enhanced Transactions API (free plan compatible)');

    while (hasMore && page < 100) {
      try {
        // Fetch transactions directly from Enhanced Transactions API
        // Note: We don't pass 'until' parameter as it's not supported - we filter by date in code
        const transactions = await this.fetchTransactions(
          accountAddress,
          before
        );

        if (transactions.length === 0) {
          hasMore = false;
          break;
        }

        console.log(`    📄 Got ${transactions.length} transactions`);

        // Filter transactions by date range
        const filteredTransactions = filterByDate(
          transactions,
          startDate,
          endDate
        );

        console.log(
          `    ✅ Filtered: ${filteredTransactions.length} of ${transactions.length} in date range`
        );

        // Extract tokenTransfers and filter by mint
        const transfers = await this.processTransactions(
          filteredTransactions,
          filterMint
        );
        totalTransfers += transfers;

        // Update pagination cursor
        const { before: newBefore, shouldStop } = updatePagination(
          transactions,
          startDate
        );
        before = newBefore;

        if (shouldStop) {
          if (newBefore) {
            console.log(
              `  ✅ Reached start date (${startDate.toISOString()}), stopping backfill`
            );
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
          console.error(
            `  ❌ 403 Forbidden: This endpoint may require a paid Helius plan or the account address may be invalid`
          );
          hasMore = false;
          break;
        }
        console.error(`  ❌ Error:`, error.message);
        hasMore = false;
      }
    }

    return totalTransfers;
  }

  /**
   * Process transactions and extract token transfers
   * Helper method to reduce code duplication
   */
  private async processTransactions(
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
        if (!this.majorTokenMints.includes(transfer.mint)) {
          continue;
        }

        await this.storeTokenTransfer(tx, transfer);
        totalTransfers++;
      }
    }

    return totalTransfers;
  }

  /**
   * Store token transfer with idempotent write
   */
  private async storeTokenTransfer(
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

      await this.storeTransfer(transferData);
    } catch (error) {
      console.error(`  ❌ Error storing transfer:`, error);
    }
  }

  /**
   * Fetch transactions from Helius Enhanced Transactions API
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
          `API error: ${error.response?.status} - ${
            errorMessage || error.response?.statusText
          }`
        );
      }
      throw error;
    }
  }

  /**
   * Store transfer in database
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
          transfer.dataSource || 'backfilled', // Mark as backfilled data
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
    await this.dbClient.end();
  }
}
