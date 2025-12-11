# Token Transfer Indexer

# Solana Token Transfer Indexing Solution

This document describes a production-ready system for indexing ~30 days of token transfer data from Solana, addressing three core challenges: streaming new data, handling failures and recovery, and backfilling historical data.

## Architecture Overview

![image.png](image.png)

**Components:**

- **Indexer**: Polls Helius Enhanced Transactions API, filters by slot, enqueues transfers
- **Queue (Redis)**: Decouples indexing from database, enables horizontal scaling
- **Database (PostgreSQL)**: Stores transfers with idempotent inserts
- **Workers**: Process queue messages and write to database
- **Recovery Service**: Detects gaps and backfills missing data

**Key Design Decisions:**

- Polling over WebSockets for reliability and simpler error handling
- PostgreSQL + Redis for durability and scalability
- Slot-based checkpointing for precise recovery
- Idempotent writes prevent duplicates on retries
- Automatic fallback when Redis unavailable

**Data Flow**: Indexer → Redis Queue → Workers → PostgreSQL. If Redis fails, indexer writes directly to database.

---

## 1. Streaming New Data

### Why Polling?

Solana slots move quickly, and enterprise customers need predictable ingestion. Polling offers:

- Independent, stateless requests
- Easy retry logic and exponential backoff
- Rate control (adjust polling interval)
- Simpler to operate for teams new to Solana

### Implementation

The indexer polls the Enhanced Transactions API for each token mint, filters by slot number to process only new transactions, and stores them via queue (with automatic fallback to direct DB writes).

```tsx
async function startPolling(): Promise<void> {
  let lastCheckedSlot = await loadCheckpoint('indexer') || 0;

  const poll = async () => {
    const currentSlot = await getCurrentSlot();

    for (const tokenMint of config.majorTokenMints) {
      const response = await axios.get(
        `${BASE_URL}/addresses/${tokenMint}/transactions`,
        {
          params: {
            'api-key': config.heliusApiKey,
            type: 'TRANSFER',
            limit: 100
          }
        }
      );

      for (const tx of [response.data](http://response.data) || []) {
        if (tx.slot && tx.slot > lastCheckedSlot) {
          await processTransaction(tx);
          lastCheckedSlot = Math.max(lastCheckedSlot, tx.slot);
        }
      }
    }

    await saveCheckpoint('indexer', lastCheckedSlot);
    setTimeout(poll, config.pollingIntervalMs);
  };

  poll();
}
```

**Transaction processing** extracts token transfers and stores them with metadata:

```tsx
async function processTransaction(tx: any): Promise<void> {
  for (const transfer of tx.tokenTransfers || []) {
    const transferData = {
      signature: tx.signature,
      slot: tx.slot,
      timestamp: new Date(tx.timestamp * 1000),
      tokenMint: [transfer.mint](http://transfer.mint),
      fromAccount: transfer.fromUserAccount,
      toAccount: transfer.toUserAccount,
      amount: transfer.tokenAmount,
      decimals: transfer.decimals,
      dataSource: 'streamed'
    };

    await storeTransfer(transferData);
  }
}
```

**Key features:**

- Configurable polling interval (default: 10 seconds)
- Automatic exponential backoff on rate limits
- Slot-based filtering ensures no duplicates or gaps
- Periodic checkpointing for recovery

---

## 2. Failure Handling & Recovery

The system is designed to handle various failure scenarios gracefully, ensuring no data loss and minimal downtime.

### Failure Scenarios

| **Failure Scenario**              | **How It's Handled**                                                                                                                    | **Recovery Mechanism**                                                                                           | **Data Impact**                                                                    |
| --------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------- |
| API timeout / Rate limiting       | Exponential backoff with configurable retry attempts (starting at 1s, max 32s). System continues processing other tokens while waiting. | Slot-based checkpointing ensures resume from exact point after cooldown period. Recovery service fills any gaps. | No data loss. Temporary delay in processing.                                       |
| Redis unavailable                 | Automatic fallback to direct database writes within 5s timeout. Periodic reconnection attempts every 30s.                               | System operates in degraded mode without queue benefits. Returns to normal mode once Redis reconnects.           | No data loss. Reduced throughput and no horizontal scaling during outage.          |
| Database connection lost          | Connection pool automatically attempts reconnection. Queue buffers pending writes for up to 10 minutes.                                 | Queued messages persist in Redis. Workers retry failed inserts with exponential backoff.                         | No data loss if Redis available. Processing resumes automatically on reconnection. |
| Worker crash                      | Message locks expire after 60s. Another worker automatically picks up the message from queue.                                           | Idempotent inserts prevent duplicates. Message reprocessing is safe due to signature-based uniqueness.           | No data loss. Brief delay while lock expires and message is reprocessed.           |
| Process crash / Network partition | Checkpoint before failure preserved in database. Fallback mode activates if queue unreachable.                                          | On restart, recovery service detects gap between last checkpoint and current slot, then backfills missing data.  | No data loss. All gaps automatically detected and filled by recovery service.      |

### Multi-Layered Recovery Strategy

The system uses four complementary recovery layers:

- **Slot-Based Checkpointing**: Stores the last processed slot number, enabling exact resumption after failures with no gaps or duplicates.
- **Message Queue with Peek & Lock**: Workers lock messages during processing. If a worker crashes, the lock expires after 60 seconds and another worker automatically picks up the message, preventing duplicates and message loss.
- **Automatic Fallback**: When Redis is unavailable, the system automatically switches to direct database writes without manual intervention.
- **Gap Detection & Recovery Service**: Continuously monitors for gaps between checkpoints and current slot, automatically backfilling missing data.

---

## 3. Backfilling Historical Data

### Approach

We use Helius Enhanced Transactions API with date-range filtering and cursor-based pagination. The system supports two strategies:

1. **Mint-centric**: Query each token mint directly (most efficient for major tokens)
2. **Account-centric**: Query specific wallet addresses (useful for targeted backfills)

### Automatic API Fallback

The backfiller first attempts premium RPC methods, then automatically falls back to Enhanced Transactions API if unavailable.

```tsx
async function backfillTokenMint(
  tokenMint: string,
  startDate: Date,
  endDate: Date
): Promise<number> {
  try {
    return await backfillTokenMintWithRPC(tokenMint, startDate, endDate);
  } catch (error: any) {
    if (error.message?.includes('not available') ||
        error.message?.includes('403')) {
      [logger.info](http://logger.info)('Using Enhanced Transactions API fallback');
      return await backfillTokenMintWithEnhancedAPI(tokenMint, startDate, endDate);
    }
    throw error;
  }
}
```

### Pagination with Date Filtering

```tsx
async function backfillTokenMintWithEnhancedAPI(
  tokenMint: string,
  startDate: Date,
  endDate: Date
): Promise<number> {
  let before: string | undefined;
  let page = 0;
  let hasMore = true;

  while (hasMore && page < 1000) {
    const response = await axios.get(
      `${BASE_URL}/addresses/${tokenMint}/transactions`,
      {
        params: {
          'api-key': config.heliusApiKey,
          type: 'TRANSFER',
          before
        }
      }
    );

    const transactions = [response.data](http://response.data) || [];
    const filtered = filterByDate(transactions, startDate, endDate);

    await processTransactions(filtered, tokenMint);

    before = transactions[transactions.length - 1]?.signature;
    hasMore = transactions.length === 100;
    page++;

    await delay(200); // Rate limiting
  }
}
```

**Key features:**

- Cursor-based pagination using transaction signatures
- Date filtering ensures only requested period is backfilled
- Periodic checkpointing allows resume from last processed date
- Rate limiting prevents API throttling

---

## 4. Production Considerations

### Scalability

- Multiple indexer instances (shard by token mint)
- Parallel queue workers
- Database connection pooling
- Adjust polling frequency and checkpoint intervals
- Scale PostgreSQL and Redis as needed

### Monitoring

**Track**: Queue size, processing rate, checkpoint lag, error rates, fallback mode status

**Tools**: Prometheus + Grafana, structured logging, threshold alerts

### Data Integrity

**Deduplication**: Signature-based uniqueness with `ON CONFLICT DO NOTHING`

**Consistency**: Slot-based checkpointing tracks exact blockchain position

**Validation**: Timestamp, address format, and amount validation before storage

---

## Quick Start

```bash
# Start PostgreSQL container
docker run --name solana-postgres \
  -e POSTGRES_PASSWORD=password \
  -e POSTGRES_DB=solana_index \
  -p 5432:5432 \
  -d postgres:15

# Start Redis container (optional, for message queue)
docker run --name redis \
  -p 6379:6379 \
  -d redis:7-alpine

# Setup database
export DATABASE_URL="postgresql://postgres:[password@localhost:5432](mailto:password@localhost:5432)/solana_index"
npm run setup-db

# Configure environment variables
export HELIUS_API_KEY=your_api_key_here
export REDIS_URL=redis://[localhost:6379](http://localhost:6379)
export POLL_INTERVAL=10000

# Start the indexer
npm run start:indexer

# Start workers (in separate terminals)
npm run start:worker
```

---

This solution provides a production-ready foundation for indexing Solana token transfers with robust failure handling, efficient backfilling, and horizontal scalability.
