import { Client } from 'pg';
import axios, { AxiosError } from 'axios';
import { TokenTransfer } from './types';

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
    const endDate = new Date();
    const startDate = new Date();
    startDate.setDate(startDate.getDate() - 30);

    console.log(
      `📅 Backfilling from ${startDate.toISOString()} to ${endDate.toISOString()}`
    );
    console.log('🔄 Using mint-centric approach:\n');

    for (const tokenMint of this.majorTokenMints) {
      console.log(`\n🪙 Processing token mint: ${tokenMint}`);
      await this.backfillTokenMintCentric(tokenMint, startDate, endDate);
      await this.delay(1000);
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
    const endDate = new Date();
    const startDate = new Date();
    startDate.setDate(startDate.getDate() - days);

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
          await this.delay(200); // Rate limiting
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
        const filteredTransactions = transactions.filter((tx: any) => {
          const txTimestamp = tx.timestamp || tx.blockTime;
          if (!txTimestamp) return false;
          const txDate = new Date(txTimestamp * 1000);
          return txDate >= startDate && txDate <= endDate;
        });

        console.log(
          `    📄 Page ${page + 1}: Got ${transactions.length} transactions, ${
            filteredTransactions.length
          } in date range`
        );

        // Process each transaction
        for (const tx of filteredTransactions) {
          if (!tx.tokenTransfers || tx.tokenTransfers.length === 0) {
            continue;
          }

          // Only process transfers for this mint
          for (const transfer of tx.tokenTransfers) {
            if (transfer.mint !== tokenMint) {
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

        // Update pagination cursor
        if (transactions.length > 0) {
          const lastTx = transactions[transactions.length - 1];
          before = lastTx.signature;

          // Check if we've reached the start date
          const lastTxTimestamp = lastTx.timestamp || lastTx.blockTime;
          if (lastTxTimestamp) {
            const lastTxDate = new Date(lastTxTimestamp * 1000);
            if (lastTxDate < startDate) {
              console.log(
                `  ✅ Reached start date (${startDate.toISOString()}), stopping backfill`
              );
              hasMore = false;
              break;
            }
          }
        } else {
          hasMore = false;
        }

        await this.delay(200);
        page++;
      } catch (error) {
        if (axios.isAxiosError(error)) {
          const axiosError = error as AxiosError;
          if (axiosError.response?.status === 429) {
            console.log('  ⏳ Rate limited, waiting 5 seconds...');
            await this.delay(5000);
            continue;
          }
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

        // Check if it's a permanent error (method not available, 403, etc.)
        const isPermanentError =
          error.message?.includes('not available') ||
          error.message?.includes('requires Developer plan') ||
          (axios.isAxiosError(error) && error.response?.status === 403) ||
          (axios.isAxiosError(error) && error.response?.status === 401);

        if (isPermanentError || retryCount >= maxRetries) {
          console.log(
            `  ⚠️  getTransactionsForAddress not available or failed after ${retryCount} attempts`
          );
          console.log(
            `  🔄 Falling back to Enhanced Transactions API (free plan compatible)...`
          );
          break;
        }

        // Temporary error - retry with exponential backoff
        const backoffMs = Math.min(1000 * Math.pow(2, retryCount - 1), 5000);
        console.log(
          `  ⚠️  Error (attempt ${retryCount}/${maxRetries}): ${error.message}`
        );
        console.log(`  ⏳ Retrying in ${backoffMs}ms...`);
        await this.delay(backoffMs);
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
        for (const tx of transactions) {
          if (!tx.tokenTransfers || tx.tokenTransfers.length === 0) {
            continue;
          }

          // Process each token transfer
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

        // Check if we have more pages
        if (!paginationToken) {
          hasMore = false;
        }

        page++;
        await this.delay(200); // Rate limiting (100 credits per request)
      } catch (error: any) {
        if (axios.isAxiosError(error)) {
          const axiosError = error as AxiosError;
          if (axiosError.response?.status === 429) {
            console.log('  ⏳ Rate limited, waiting 5 seconds...');
            await this.delay(5000);
            continue;
          }
          // Permanent errors (403, 401) should trigger fallback
          if (
            axiosError.response?.status === 403 ||
            axiosError.response?.status === 401
          ) {
            throw error; // Re-throw to trigger fallback
          }
        }
        // Check for permanent RPC errors
        if (
          error.message?.includes('not available') ||
          error.message?.includes('requires Developer plan')
        ) {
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

        // Filter transactions by date range (in code, since API filtering may be limited)
        const filteredTransactions = transactions.filter((tx) => {
          const txTimestamp = tx.timestamp || tx.blockTime;
          if (!txTimestamp) return false;
          const txDate = new Date(txTimestamp * 1000);
          return txDate >= startDate && txDate <= endDate;
        });

        console.log(
          `    ✅ Filtered: ${filteredTransactions.length} of ${transactions.length} in date range`
        );

        // Extract tokenTransfers and filter by mint
        for (const tx of filteredTransactions) {
          if (!tx.tokenTransfers || tx.tokenTransfers.length === 0) {
            continue;
          }

          // Process each token transfer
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

        // Update pagination cursor (use signature from last transaction)
        if (transactions.length > 0) {
          const lastTx = transactions[transactions.length - 1];
          before = lastTx.signature;

          // Check if we've reached the start date
          const lastTxTimestamp = lastTx.timestamp || lastTx.blockTime;
          if (lastTxTimestamp) {
            const lastTxDate = new Date(lastTxTimestamp * 1000);
            if (lastTxDate < startDate) {
              console.log(
                `  ✅ Reached start date (${startDate.toISOString()}), stopping backfill`
              );
              hasMore = false;
              break;
            }
          }
        } else {
          hasMore = false;
        }

        page++;
        await this.delay(200); // Rate limiting
      } catch (error: any) {
        if (axios.isAxiosError(error)) {
          const axiosError = error as AxiosError;
          if (axiosError.response?.status === 429) {
            console.log('  ⏳ Rate limited, waiting 5 seconds...');
            await this.delay(5000);
            continue;
          }
          if (axiosError.response?.status === 403) {
            console.error(
              `  ❌ 403 Forbidden: This endpoint may require a paid Helius plan or the account address may be invalid`
            );
            hasMore = false;
            break;
          }
        }
        console.error(`  ❌ Error:`, error.message);
        hasMore = false;
      }
    }

    return totalTransfers;
  }

  /**
   * Step 1: Get transaction signatures for an address
   * Uses getTransactionsForAddress (Helius RPC method)
   */
  private async getTransactionsForAddress(
    address: string,
    before?: string,
    until?: Date
  ): Promise<string[]> {
    try {
      const params: any = {
        address: address,
        limit: 1000,
      };

      if (before) {
        params.before = before;
      }

      if (until) {
        params.until = Math.floor(until.getTime() / 1000); // Unix timestamp
      }

      const response = await axios.post(
        `${this.rpcUrl}/?api-key=${this.heliusApiKey}`,
        {
          jsonrpc: '2.0',
          id: 1,
          method: 'getTransactionsForAddress',
          params: [params],
        },
        { timeout: 30000 }
      );

      if (response.data.error) {
        throw new Error(`RPC error: ${response.data.error.message}`);
      }

      // Extract signatures from response
      // Response format might be array of signatures or array of transaction objects
      const result = response.data.result || [];

      if (result.length === 0) {
        return [];
      }

      // Check if first item is a string (signature) or object (transaction)
      if (typeof result[0] === 'string') {
        return result;
      } else {
        // Extract signatures from transaction objects
        return result
          .map((tx: any) => tx.signature || tx.transaction?.signatures?.[0])
          .filter(Boolean);
      }
    } catch (error: any) {
      console.error(
        `  ❌ Error getting transactions for address:`,
        error.message
      );
      throw error;
    }
  }

  /**
   * Step 2: Get enhanced transaction details using /v0/transactions
   */
  private async getEnhancedTransactions(signatures: string[]): Promise<any[]> {
    try {
      // Batch signatures (API might have limits)
      const batchSize = 100;
      const batches: string[][] = [];

      for (let i = 0; i < signatures.length; i += batchSize) {
        batches.push(signatures.slice(i, i + batchSize));
      }

      const allTransactions: any[] = [];

      for (const batch of batches) {
        const response = await axios.post(
          `${this.baseUrl}/transactions`,
          {
            transactions: batch,
          },
          {
            params: {
              'api-key': this.heliusApiKey,
            },
            timeout: 30000,
          }
        );

        const transactions = response.data || [];
        if (Array.isArray(transactions)) {
          allTransactions.push(...transactions);
        } else if (transactions.transactions) {
          allTransactions.push(...transactions.transactions);
        }

        await this.delay(100); // Rate limiting between batches
      }

      return allTransactions;
    } catch (error: any) {
      console.error(`  ❌ Error getting enhanced transactions:`, error.message);
      throw error;
    }
  }

  /**
   * Step 3: Store token transfer with idempotent write
   */
  private async storeTokenTransfer(
    transaction: any,
    transfer: any
  ): Promise<void> {
    try {
      const timestamp = transaction.timestamp || transaction.blockTime;
      if (!timestamp) {
        return;
      }

      const timestampNum =
        typeof timestamp === 'number' ? timestamp : parseInt(timestamp);
      if (isNaN(timestampNum) || timestampNum <= 0) {
        return;
      }

      const transferData: TokenTransfer = {
        signature: transaction.signature,
        slot: transaction.slot || 0,
        timestamp: new Date(timestampNum * 1000),
        tokenMint: transfer.mint,
        fromAccount: transfer.fromUserAccount || transfer.from,
        toAccount: transfer.toUserAccount || transfer.to,
        amount:
          transfer.tokenAmount?.toString() ||
          transfer.amount?.toString() ||
          '0',
        decimals: transfer.tokenAmount?.decimals || transfer.decimals || 0,
        fee: transaction.fee || undefined,
        dataSource: 'backfilled', // Mark as backfilled
      };

      await this.storeTransfer(transferData);
    } catch (error) {
      console.error(`  ❌ Error storing transfer:`, error);
    }
  }

  /**
   * Old method - kept for backward compatibility
   */
  private async backfillToken(
    tokenMint: string,
    startDate: Date,
    endDate: Date
  ): Promise<void> {
    let before: string | undefined = undefined;
    let totalFetched = 0;
    let hasMore = true;
    let page = 0;

    while (hasMore && page < 100) {
      // Limit pages to prevent infinite loops
      try {
        // Try without 'until' parameter - API might not support it
        // We'll filter by date in code instead
        const transactions = await this.fetchTransactions(
          tokenMint,
          before
          // Removed 'until' parameter - filter by date in code instead
        );

        if (transactions.length === 0) {
          hasMore = false;
          break;
        }

        // Filter transactions by date range
        const filteredTransactions = transactions.filter((tx: any) => {
          const txTimestamp = tx.timestamp || tx.blockTime;
          if (!txTimestamp) return false;
          const txDate = new Date(txTimestamp * 1000);
          // Include transactions within the date range
          return txDate >= startDate && txDate <= endDate;
        });

        // Debug: Log date range of fetched transactions (first page only)
        if (page === 0 && transactions.length > 0) {
          const firstTx = transactions[0];
          const lastTx = transactions[transactions.length - 1];
          const firstDate = firstTx.timestamp
            ? new Date(firstTx.timestamp * 1000).toISOString()
            : 'N/A';
          const lastDate = lastTx.timestamp
            ? new Date(lastTx.timestamp * 1000).toISOString()
            : 'N/A';
          console.log(
            `  📅 Date range of fetched transactions: ${lastDate} to ${firstDate}`
          );
          console.log(
            `  📅 Target range: ${startDate.toISOString()} to ${endDate.toISOString()}`
          );
          console.log(
            `  ✅ Filtered: ${filteredTransactions.length} of ${transactions.length} in date range`
          );
        }

        for (const tx of filteredTransactions) {
          await this.processTransaction(tx);
          totalFetched++;
        }

        // Check if we've gone past the start date
        if (transactions.length > 0) {
          const lastTx = transactions[transactions.length - 1];
          const lastTxTimestamp = lastTx.timestamp || lastTx.blockTime;
          if (lastTxTimestamp) {
            const lastTxDate = new Date(lastTxTimestamp * 1000);
            if (lastTxDate < startDate) {
              // All remaining transactions are before start date
              console.log(
                `  ✅ Reached start date (${startDate.toISOString()}), stopping backfill`
              );
              hasMore = false;
              break;
            }
          }
        }

        before = transactions[transactions.length - 1].signature;

        // Check if we've reached the start date
        const lastTx = transactions[transactions.length - 1];
        const lastTxTimestamp = lastTx.timestamp || lastTx.blockTime;
        if (lastTxTimestamp) {
          const lastTxDate = new Date(lastTxTimestamp * 1000);
          if (lastTxDate < startDate) {
            hasMore = false;
          }
        }

        console.log(
          `  📊 Page ${page + 1}: Fetched ${
            transactions.length
          } transactions (total: ${totalFetched})`
        );

        await this.delay(200);
        page++;
      } catch (error) {
        if (axios.isAxiosError(error)) {
          const axiosError = error as AxiosError;
          if (axiosError.response?.status === 429) {
            console.log('  ⏳ Rate limited, waiting 5 seconds...');
            await this.delay(5000);
            continue;
          }
        }
        console.error(`  ❌ Error fetching transactions:`, error);
        hasMore = false;
      }
    }

    console.log(`  ✅ Completed: ${totalFetched} transactions processed`);
  }

  /**
   * Fetch transactions from Helius Enhanced Transactions API
   */
  private async fetchTransactions(
    address: string,
    before?: string,
    until?: Date
  ): Promise<any[]> {
    const url = `${this.baseUrl}/addresses/${address}/transactions`;

    const params: any = {
      'api-key': this.heliusApiKey,
      type: 'TRANSFER',
      // Note: 'limit' parameter not supported by this endpoint
      // API returns default number of transactions per page
    };

    if (before) {
      params.before = before;
    }

    // Note: The 'until' parameter might not be supported for all endpoints
    // If it fails, we'll filter by date in code instead
    // Try without 'until' first - if API supports it, use Unix timestamp
    if (until) {
      // Try Unix timestamp format (Helius API might expect this)
      params.until = Math.floor(until.getTime() / 1000);
    }

    try {
      const response = await axios.get(url, {
        params,
        timeout: 30000,
      });
      return response.data || [];
    } catch (error) {
      if (axios.isAxiosError(error)) {
        // Log detailed error for debugging
        const errorData = error.response?.data;
        const errorMessage =
          errorData?.error?.message ||
          errorData?.message ||
          error.response?.statusText;
        console.error(`❌ API Error Details:`, {
          status: error.response?.status,
          message: errorMessage,
          url: url,
          params: params,
          errorData: errorData,
        });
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
   * Process a transaction and extract token transfers
   */
  private async processTransaction(transaction: any): Promise<void> {
    try {
      if (
        !transaction.tokenTransfers ||
        transaction.tokenTransfers.length === 0
      ) {
        return;
      }

      for (const transfer of transaction.tokenTransfers) {
        if (!this.majorTokenMints.includes(transfer.mint)) {
          continue;
        }

        // Helius API uses 'timestamp' field (Unix timestamp in seconds)
        const timestamp =
          transaction.timestamp ||
          transaction.blockTime ||
          transaction.block_time;

        if (!timestamp) {
          console.warn(
            `⚠️  Skipping transaction ${transaction.signature}: missing timestamp`
          );
          continue;
        }

        const timestampNum =
          typeof timestamp === 'number' ? timestamp : parseInt(timestamp);

        if (isNaN(timestampNum) || timestampNum <= 0) {
          console.warn(
            `⚠️  Skipping transaction ${transaction.signature}: invalid timestamp`
          );
          continue;
        }

        const transferData: TokenTransfer = {
          signature: transaction.signature,
          slot: transaction.slot || 0,
          timestamp: new Date(timestampNum * 1000),
          tokenMint: transfer.mint,
          fromAccount: transfer.fromUserAccount || transfer.from,
          toAccount: transfer.toUserAccount || transfer.to,
          amount:
            transfer.tokenAmount?.toString() ||
            transfer.amount?.toString() ||
            '0',
          decimals: transfer.tokenAmount?.decimals || transfer.decimals || 0,
          fee: transaction.fee || null,
          dataSource: 'backfilled', // Mark as backfilled
        };

        await this.storeTransfer(transferData);
      }
    } catch (error) {
      console.error(
        `❌ Error processing transaction ${transaction.signature}:`,
        error
      );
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
   * Utility: Delay function for rate limiting
   */
  private delay(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }

  /**
   * Graceful shutdown
   */
  async shutdown(): Promise<void> {
    await this.dbClient.end();
  }
}
