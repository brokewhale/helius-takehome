# Solana Token Transfer Indexer

A production-ready TypeScript application for indexing token transfers on Solana using Helius services. This solution addresses real-time streaming, failure recovery, historical data backfilling, and data loss prevention.

## Features

- ✅ **Real-time streaming** of token transfers via Helius Enhanced Transactions API (polling mode)
- ✅ **Historical backfilling** using Helius Enhanced Transactions API with automatic fallback
- ✅ **Failure recovery** with checkpointing and automatic reconnection
- ✅ **Message queue** (Redis) to prevent data loss during database outages
- ✅ **Automatic fallback** from Redis queue to direct DB writes when Redis is unavailable
- ✅ **Idempotent processing** to prevent duplicate entries
- ✅ **Rate limiting** to respect API limits
- ✅ **PostgreSQL storage** with optimized indexes
- ✅ **Zero data loss** architecture with multiple fallback mechanisms

## Prerequisites

- Node.js 18+ and npm
- PostgreSQL 12+ database
- Redis (optional, for message queue - recommended for production)
- Helius API key ([Get one here](https://dashboard.helius.dev))

---

## Quick Start

### 1. Install Dependencies

```bash
npm install
```

### 2. Set Up Database

#### Using Docker (Recommended)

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

# Set up schema (choose one method):
# Method 1: Using Docker's psql
docker exec -i solana-postgres psql -U postgres -d solana_index < database/schema.sql

# Method 2: Using Node.js script (no psql needed)
export DATABASE_URL="postgresql://postgres:password@localhost:5432/solana_index"
npm run setup-db
```

#### Using Local PostgreSQL

```bash
# Create database
createdb solana_index

# Set up schema (choose one method):
# Method 1: Using psql
psql -d solana_index -f database/schema.sql

# Method 2: Using Node.js script (no psql needed)
export DATABASE_URL="postgresql://postgres:password@localhost:5432/solana_index"
npm run setup-db
```

### 3. Get Helius API Key

1. Go to [Helius Dashboard](https://dashboard.helius.dev)
2. Sign up or log in
3. Create a new API key
4. Copy the API key

### 4. Configure Environment

Create a `.env` file in the project root:

```bash
cp env.example .env
```

Edit `.env` and add your credentials:

```env
HELIUS_API_KEY=your-actual-api-key-here
DATABASE_URL=postgresql://postgres:password@localhost:5432/solana_index
REDIS_URL=redis://localhost:6379
USE_QUEUE=true
```

### 5. Test Connections

Verify everything is set up correctly:

```bash
npm run check-setup
```

This will check:

- ✅ Database connection
- ✅ Helius API connection
- ✅ Redis connection (if enabled)
- ✅ Database schema

### 6. Run the Application

#### Option A: Backfill Historical Data (One-time)

```bash
npm run backfill
```

This will fetch the last 30 days of token transfer data for major tokens (USDC, USDT, SOL).

#### Option B: Start Real-time Indexing

**Without message queue (simple mode):**

```bash
npm start
```

**With message queue (recommended for production):**

```bash
# Terminal 1: Start indexer
npm start

# Terminal 2: Start worker
npm run worker
```

#### Option C: Backfill for Specific Account

```bash
# Backfill last 30 days for a specific account
npm run backfill-account -- --backfill-account=ACCOUNT_ADDRESS

# Backfill last 7 days for a specific account
npm run backfill-account -- --backfill-account=ACCOUNT_ADDRESS --days=7
```

#### Option D: Recovery Mode

If the service was interrupted, run recovery:

```bash
npm run recover
```

---

## Architecture

### Message Queue Pattern (Recommended)

When `USE_QUEUE=true`:

```
Helius API → Indexer → Redis Queue → Worker → Database
```

**Benefits:**

- Prevents data loss during database outages
- Decouples indexing from database writes
- Automatic recovery of crashed workers
- Fallback to direct DB writes if Redis is unavailable

### Direct Write Mode

When `USE_QUEUE=false`:

```
Helius API → Indexer → Database
```

**Use case:** Simple deployments without Redis

### Failure Recovery

The system includes multiple fallback mechanisms:

1. **Redis Down**: Automatically switches to direct DB writes
2. **Database Down**: Messages queue in Redis (with queue enabled)
3. **Worker Down**: Messages remain in queue, recovered on restart
4. **Indexer Restart**: Resumes from last checkpoint, no duplicate processing

---

## Message Queue System

### Overview

The message queue system prevents data loss when the database is unavailable. Instead of writing directly to the database, transactions are queued in Redis and processed by a separate worker.

### Architecture

```
┌─────────────┐
│   Helius    │──┐
│     API     │  │
└─────────────┘  │
                 ├──► ┌──────────────┐
┌─────────────┐  │    │   Indexer    │
│   Helius    │──┤    │  (Ingester)  │
│     API     │  │    └──────┬───────┘
└─────────────┘  │           │
                 │           ▼
                 │    ┌──────────────┐
                 │    │ Redis Queue  │ ◄─── Buffer (prevents data loss)
                 │    └──────┬───────┘
                 │           │
                 │           ▼
                 │    ┌──────────────┐
                 │    │   Worker     │
                 │    │  (Processor)  │
                 │    └──────┬───────┘
                 │           │
                 └───────────┼───────────┐
                             │           │
                             ▼           │
                    ┌──────────────┐    │
                    │  PostgreSQL   │    │
                    │   Database    │    │
                    └──────────────┘    │
                                        │
                    If DB fails ────────┘
                    Queue continues to buffer
```

### How It Works

#### 1. Ingestion (Indexer)

- Polls Helius API for new transactions
- **Immediately** enqueues transactions to Redis (non-blocking)
- Never waits for database writes
- Continues working even if DB is down

#### 2. Queue (Redis)

- Stores transactions in a list
- Implements **peek & lock** pattern:
  - Worker "peeks" at next message
  - Message becomes invisible for 30 seconds (lock)
  - If processing succeeds → acknowledge → delete
  - If processing fails → lock expires → message becomes visible again

#### 3. Processing (Worker)

- Continuously processes messages from queue
- Writes to database with retry logic
- If DB is down → retries with exponential backoff
- When DB recovers → automatically drains backlog

### Setup Instructions

#### 1. Install Redis

**macOS (Homebrew):**

```bash
brew install redis
brew services start redis
```

**Docker:**

```bash
docker run -d -p 6379:6379 --name redis redis:latest
```

**Linux:**

```bash
sudo apt-get install redis-server
sudo systemctl start redis
```

#### 2. Configure Environment

Add to your `.env` file:

```bash
USE_QUEUE=true
REDIS_URL=redis://localhost:6379
```

#### 3. Start Services

**Terminal 1 - Start Indexer (Ingester):**

```bash
npm start
```

**Terminal 2 - Start Worker (Processor):**

```bash
npm run worker
```

### Benefits

✅ **Zero Data Loss** - Transactions are queued even if DB is down  
✅ **Decoupling** - Indexer and database are completely decoupled  
✅ **Resilience** - Worker crashes? Locks expire, messages retry  
✅ **Scalability** - Run multiple workers for parallel processing

### Monitoring

**Check Queue Size:**

```bash
redis-cli LLEN token_transfers:queue
```

**Check Processing Count:**

```bash
redis-cli KEYS token_transfers:processing:*
```

**Monitor Queue in Real-Time:**

```bash
redis-cli MONITOR
```

### Testing the System

**Test Normal Operation:**

```bash
# Terminal 1: Start indexer
npm start

# Terminal 2: Start worker
npm run worker

# Should see transactions being processed
```

**Test DB Failure Recovery:**

```bash
# Start both services
npm start  # Terminal 1
npm run worker  # Terminal 2

# Stop PostgreSQL
docker stop solana-postgres

# Watch queue fill up (in Redis)
redis-cli LLEN token_transfers:queue

# Restart PostgreSQL
docker start solana-postgres

# Watch worker drain the queue automatically
```

### Configuration

**Queue Settings** (edit `src/queue.ts`):

- `lockTimeout`: How long a message is locked (default: 30 seconds)
- `queueKey`: Redis key for queue (default: `token_transfers:queue`)

**Worker Settings** (edit `src/worker.ts`):

- `maxRetries`: Maximum retry attempts (default: 5)
- `processingInterval`: How often to check queue (default: 100ms)

---

## Redis Fallback Mechanism

### Overview

The system includes automatic fallback to direct database writes when Redis is unavailable. This ensures **zero data loss** even if Redis goes down.

### How It Works

**Normal Operation (Redis Available):**

```
Helius API → Indexer → Redis Queue → Worker → Database
```

**Fallback Mode (Redis Down):**

```
Helius API → Indexer → Database (direct write)
```

### Automatic Detection

The indexer automatically detects Redis failures:

1. **Initial Connection Test**: Tests Redis on startup
2. **Runtime Monitoring**: Checks Redis health every 30 seconds
3. **Per-Request Timeout**: Each enqueue has a 2-second timeout
4. **Failure Tracking**: Counts consecutive failures

### Fallback Triggers

Fallback mode activates when:

- Redis connection fails on startup
- Redis times out during enqueue (2 seconds)
- Redis health check fails
- Redis connection is lost during operation

### Automatic Recovery

When Redis recovers:

- Health check detects Redis is back
- Automatically switches back to queue mode
- Logs the recovery event
- Continues normal operation

### Status Messages

**Normal Mode:**

```
Message queue enabled - current queue size: 0
```

**Fallback Mode:**

```
Redis unavailable - switching to fallback mode (direct DB writes)
Data will be written directly to database until Redis recovers
Connected to database for fallback mode
```

**Recovery:**

```
Redis recovered - switching back to queue mode
```

### Testing the Fallback

**Test Scenario 1: Redis Down on Startup**

```bash
# Stop Redis
redis-cli shutdown
# OR
docker stop redis

# Start indexer
npm start

# Should see:
# Redis unavailable - switching to fallback mode
# Connected to database for fallback mode
```

**Test Scenario 2: Redis Goes Down During Operation**

```bash
# Start indexer and worker
npm start  # Terminal 1
npm run worker  # Terminal 2

# Stop Redis while running
redis-cli shutdown

# Indexer should:
# 1. Detect failure on next enqueue
# 2. Switch to fallback mode
# 3. Continue writing to DB directly
```

**Test Scenario 3: Redis Recovery**

```bash
# With Redis down (fallback mode active)
# Restart Redis
redis-server
# OR
docker start redis

# Indexer should detect recovery within 30 seconds:
# ✅ Redis recovered - switching back to queue mode
```

### Benefits

✅ **Zero Data Loss**: Always writes to database, even if Redis fails  
✅ **Automatic**: No manual intervention needed  
✅ **Transparent**: Clear logging of mode switches  
✅ **Resilient**: Handles Redis outages gracefully  
✅ **Self-Healing**: Automatically recovers when Redis comes back

### Summary

The system now handles **all failure scenarios**:

- ✅ Database down → Queue buffers (worker handles)
- ✅ Worker down → Queue buffers (auto-recovery)
- ✅ Redis down → Direct DB writes (fallback mode)
- ✅ All up → Normal queue operation

**Result: Zero data loss in all scenarios!**

---

## Backfilling Guide

### Table Structure

**Single Table with `data_source` Field** ✅

All data (streamed + backfilled) is stored in the `token_transfers` table with a `data_source` field that distinguishes:

- `'streamed'` - Real-time data from the indexer
- `'backfilled'` - Historical data from backfilling

**Why Single Table?**

- ✅ Simple queries: `SELECT * FROM token_transfers WHERE data_source = 'backfilled'`
- ✅ Easy to combine streamed and backfilled data
- ✅ Single table to manage
- ✅ Can still filter by source easily
- ✅ Same schema for both data types

**Query Examples:**

```sql
-- Get only backfilled data
SELECT * FROM token_transfers WHERE data_source = 'backfilled';

-- Get only streamed data
SELECT * FROM token_transfers WHERE data_source = 'streamed';

-- Get all data
SELECT * FROM token_transfers;

-- Count by source
SELECT data_source, COUNT(*) FROM token_transfers GROUP BY data_source;
```

### Automatic API Fallback

The backfiller **automatically** tries the best available API method:

#### 1. First Attempt: `getTransactionsForAddress` RPC (Paid Plan)

**Automatically tries this first** because it offers:

- ✅ Time-based filtering at API level
- ✅ Status filtering (succeeded/failed)
- ✅ Chronological sorting
- ✅ Full transaction data in one call
- ✅ Better pagination with `paginationToken`

**Requirements:**

- Developer plan or higher (100 credits per request)
- See: https://www.helius.dev/docs/rpc/gettransactionsforaddress

#### 2. Automatic Fallback: Enhanced Transactions API (Free Plan)

**If `getTransactionsForAddress` fails** (after retries), the system **automatically falls back** to:

- Enhanced Transactions API (`/v0/addresses/{address}/transactions`)
- Works with free Helius plan
- Filters by date in code (API doesn't support `until` parameter)

**Fallback Triggers:**

- Method not available (requires paid plan)
- 403 Forbidden errors
- 401 Unauthorized errors
- Persistent errors after 3 retries

### Backfilling Approaches

#### Approach 1: Account-Specific Backfilling

Backfill token transfers for a specific account address:

**Usage:**

```bash
# Backfill last 30 days for a specific account
npm start -- --backfill-account=ACCOUNT_ADDRESS

# Backfill last 7 days for a specific account
npm start -- --backfill-account=ACCOUNT_ADDRESS --days=7
```

**What It Does:**

- Fetches transaction signatures for the account using `getTransactionsForAddress`
- Gets enhanced transaction details via `/v0/transactions` endpoint
- Extracts `tokenTransfers` from the response
- Filters for your major tokens (USDC, USDT, SOL)
- Stores transfers with idempotent writes (no duplicates)

#### Approach 2: Mint-Centric Backfilling (Default)

Backfill transfers for token mints using the mint-centric approach:

**Usage:**

```bash
# Backfill last 30 days for all major tokens (mint-centric)
npm run backfill
```

**What It Does:**

- For each major token mint (USDC, USDT, SOL):
  1. Fetches all token accounts that hold that token
  2. Processes top 100 accounts (configurable)
  3. For each account, gets transaction history
  4. Extracts token transfers matching the mint
  5. Stores in database with deduplication

**Comparison:**

| Feature         | Account-Specific                    | Mint-Centric                     |
| --------------- | ----------------------------------- | -------------------------------- |
| **Use Case**    | Single account analysis             | Comprehensive token history      |
| **Scope**       | One account                         | All accounts holding the token   |
| **Data Volume** | Limited to account                  | Can be very large                |
| **Speed**       | Fast                                | Slower (processes many accounts) |
| **Best For**    | Wallet analysis, specific addresses | General token transfer history   |

### How It Works

**Automatic Fallback Flow:**

```
1. Try getTransactionsForAddress RPC
   ↓
2. If error (403, not available, etc.)
   ↓
3. Retry up to 3 times with exponential backoff
   ↓
4. If still fails → Automatically switch to Enhanced Transactions API
   ↓
5. Continue backfilling with Enhanced API
```

**Retry Logic:**

- **Max retries:** 3 attempts
- **Backoff:** Exponential (1s, 2s, 4s)
- **Permanent errors:** Immediately fallback (403, 401, method not available)
- **Temporary errors:** Retry with backoff

### Example Output

**With Paid Plan (getTransactionsForAddress works):**

```
Running account-specific backfill for: NcLasxSu3sq921FhBniNniiQVzjSVcQk56nB26WTqG7
  Will automatically try getTransactionsForAddress first, fallback to Enhanced API if needed
Database connected for backfilling
Backfilling account NcLasxSu3sq921FhBniNniiQVzjSVcQk56nB26WTqG7
  Trying getTransactionsForAddress RPC (paid plan feature)...
    Got 100 transactions
    Got 95 transactions
  Backfill completed: 195 token transfers stored (marked as 'backfilled')
```

**With Free Plan (automatic fallback):**

```
Running account-specific backfill for: NcLasxSu3sq921FhBniNniiQVzjSVcQk56nB26WTqG7
  Will automatically try getTransactionsForAddress first, fallback to Enhanced API if needed
Database connected for backfilling
Backfilling account NcLasxSu3sq921FhBniNniiQVzjSVcQk56nB26WTqG7
  Trying getTransactionsForAddress RPC (paid plan feature)...
  getTransactionsForAddress not available or failed after 1 attempts
  Falling back to Enhanced Transactions API (free plan compatible)...
  Using Enhanced Transactions API (free plan compatible)
    Got 96 transactions
    Filtered: 96 of 96 in date range
  Backfill completed: 96 token transfers stored (marked as 'backfilled')
```

### Benefits

1. **No Configuration Needed** - System automatically uses the best available method
2. **Works on Free Plan** - Automatically falls back to free plan compatible API
3. **Works on Paid Plan** - Automatically uses premium features when available
4. **Resilient** - Handles errors gracefully with automatic fallback
5. **Simple** - No flags or configuration needed

---

## API Limitations

### Issue: Limited Historical Data on Free Plan

When running backfills, you may notice that **only recent data (4-7 days) is available**, even when requesting 30 days of history.

**Expected:** 30 days of historical data  
**Actual:** Only 4-5 days of recent data

### Why This Happens

The **Helius Enhanced Transactions API** (`/v0/addresses/{address}/transactions`) on the **free plan** has limitations:

1. **Recent Data Only**: Only returns transactions from the last 4-7 days
2. **No Deep History**: Cannot access older historical data
3. **No Configurable Limit**: The API doesn't support a `limit` parameter for historical queries

### Check Your Data

Run this to see the actual date range in your database:

```bash
npm run check-dates
```

This will show:

- What date range you requested
- What date range you actually got
- How many days of data are missing

### Solutions

#### Option 1: Use Paid Plan with `getTransactionsForAddress` (Recommended)

The system **automatically tries** `getTransactionsForAddress` RPC first, which:

- ✅ Supports unlimited historical data
- ✅ Has time-based filtering at API level
- ✅ Better pagination
- Requires Developer plan or higher (100 credits per request)

**How it works:**

- System automatically tries `getTransactionsForAddress` first
- If you have a paid plan, it will use this and get full 30 days
- If you're on free plan, it automatically falls back to Enhanced API

#### Option 2: Run Daily Backfills (Free Plan Workaround)

Since the free API only returns recent data, you can accumulate history over time:

```bash
# Run this daily (via cron job or scheduled task)
npm start -- --backfill-account=YOUR_ADDRESS --days=7
```

**Strategy:**

- Run backfills daily
- Each day captures the last 4-7 days
- Over time, you'll accumulate a longer history
- Data is deduplicated (same signature won't be stored twice)

#### Option 3: Account-Specific Backfills

For specific accounts, you might get slightly more history:

```bash
npm start -- --backfill-account=ACCOUNT_ADDRESS --days=7
```

Some accounts may have more recent transaction history available.

### Recommendations

1. **For Take-Home Exercise**: Document this limitation and explain that:

   - The system works correctly with available data
   - Free plan limitations prevent deep historical access
   - Paid plan would provide full historical data

2. **For Production**:
   - Use paid plan for historical backfills
   - Or implement daily scheduled backfills to accumulate history
   - Consider using `getTransactionsForAddress` when available

### Technical Details

The Enhanced Transactions API endpoint:

```
GET /v0/addresses/{address}/transactions?type=TRANSFER
```

**Limitations:**

- No `limit` parameter support
- No `until` parameter support (date filtering done in code)
- Returns default page size (typically 50-100 transactions)
- Only recent transactions (4-7 days) available on free plan

**Pagination:**

- Uses `before` parameter with transaction signature
- Limited to ~100 pages in code (safety limit)
- May hit API limits before reaching requested date range

### Verification

To verify what data you have:

```bash
# Check date distribution
npm run check-dates

# Check overall stats
npm run query

# Query specific date range
psql $DATABASE_URL -c "
  SELECT DATE(timestamp) as date, COUNT(*)
  FROM token_transfers
  WHERE data_source = 'backfilled'
  GROUP BY DATE(timestamp)
  ORDER BY date DESC;
"
```

---

## Project Structure

```
.
├── src/
│   ├── index.ts              # Main entry point
│   ├── types.ts               # TypeScript type definitions
│   ├── services/              # Core services
│   │   ├── indexer.ts         # Real-time streaming service
│   │   ├── backfiller.ts     # Historical data backfiller
│   │   └── recovery.ts        # Failure recovery service
│   ├── queue/                 # Message queue system
│   │   ├── queue.ts          # Redis message queue
│   │   └── worker.ts         # Queue worker (processes messages)
│   └── utils/                 # Shared utilities
│       └── utils.ts           # Utility functions
├── scripts/                   # Utility scripts
│   ├── db/                    # Database scripts
│   │   ├── setup-db.ts       # Database setup
│   │   ├── clean-db.ts        # Database cleanup
│   │   └── migrate-*.ts      # Migration scripts
│   ├── monitoring/            # Monitoring scripts
│   │   ├── status.ts         # Status check
│   │   ├── monitor.ts         # Live monitoring
│   │   ├── query-db.ts        # Database queries
│   │   ├── verify-queue.ts    # Queue verification
│   │   └── check-date-range.ts # Date range check
│   └── setup/                 # Setup scripts
│       ├── test-connection.ts # Connection testing
│       └── check-setup.ts     # Setup verification
├── database/                  # Database files
│   ├── schema.sql            # Database schema
│   └── migrations/           # Migration files
├── package.json               # Dependencies and scripts
├── tsconfig.json             # TypeScript configuration
└── README.md                 # This file
```

---

## Usage Examples

### Query Recent Transfers

```sql
-- Get all USDC transfers in the last 24 hours
SELECT * FROM token_transfers
WHERE token_mint = 'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v'
  AND timestamp > NOW() - INTERVAL '24 hours'
ORDER BY timestamp DESC
LIMIT 100;
```

### Get Transfer Statistics

```sql
-- Transfer volume by token for last 7 days
SELECT
    t.symbol,
    COUNT(*) as transfer_count,
    SUM(tt.amount) as total_volume
FROM token_transfers tt
JOIN tokens t ON tt.token_mint = t.mint_address
WHERE tt.timestamp > NOW() - INTERVAL '7 days'
GROUP BY t.symbol
ORDER BY total_volume DESC;
```

### Find Transfers for an Account

```sql
-- All transfers involving a specific account
SELECT * FROM token_transfers
WHERE from_account = 'YOUR_ACCOUNT_ADDRESS'
   OR to_account = 'YOUR_ACCOUNT_ADDRESS'
ORDER BY timestamp DESC
LIMIT 100;
```

### Check Data Source

```sql
-- See breakdown of streamed vs backfilled data
SELECT
    data_source,
    COUNT(*) as count,
    MIN(timestamp) as earliest,
    MAX(timestamp) as latest
FROM token_transfers
GROUP BY data_source;
```

---

## Configuration

### Major Token Mints

Edit `src/index.ts` to add or remove tokens to track:

```typescript
majorTokenMints: [
  'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v', // USDC
  'Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB', // USDT
  'So11111111111111111111111111111111111111112', // SOL (Wrapped)
  // Add more tokens here
],
```

### Checkpoint Interval

Adjust how often checkpoints are saved:

```typescript
checkpointInterval: 100, // Save checkpoint every 100 events
```

### Polling Interval

The indexer polls for new transactions every 10 seconds by default. This can be adjusted in `src/indexer.ts`.

---

## Available Scripts

- `npm start` - Start the indexer
- `npm run worker` - Start the queue worker (requires `USE_QUEUE=true`)
- `npm run backfill` - Backfill last 30 days of historical data
- `npm run recover` - Recover missing data after interruption
- `npm run setup-db` - Set up database schema
- `npm run build` - Build TypeScript to JavaScript
- `npm run status` - Check indexer status
- `npm run monitor` - Live monitoring dashboard
- `npm run query` - Query database
- `npm run check-setup` - Verify setup (DB, Redis, API)
- `npm run check-dates` - Check date range of backfilled data
- `npm run verify` - Verify queue and database status
- `npm run clean-db` - Drop and recreate database tables

---

## Development

### Build TypeScript

```bash
npm run build
```

### Development Mode (with watch)

```bash
npm run dev
```

---

## Troubleshooting

### Database Connection Failed

- Check PostgreSQL is running: `pg_isready`
- Verify connection string format: `postgresql://user:password@host:port/database`
- Check firewall settings

### Helius API Failed

- Verify API key is correct
- Check API key has proper permissions
- Ensure you have API credits available

### Schema Errors

- Make sure you ran `database/schema.sql` against the correct database
- Check database user has CREATE TABLE permissions
- Verify tables don't already exist (drop them first if needed)

### WebSocket Connection Issues

- The indexer uses polling mode by default (more reliable)
- Enhanced WebSockets require a premium Helius plan

### Redis Connection Issues

- If Redis is unavailable, the indexer automatically falls back to direct DB writes
- Check Redis is running: `redis-cli ping`
- Verify `REDIS_URL` in `.env`

### Rate Limiting

If you encounter rate limiting:

- Increase delays in `backfiller.ts`
- Process fewer tokens concurrently
- Consider upgrading your Helius plan

### Missing Transactions

- Run recovery: `npm run recover`
- Check checkpoint is being saved
- Verify transaction parsing logic
- Check queue status: `npm run verify`

### Worker Not Processing

- Ensure Redis is running
- Check worker logs for errors
- Verify `USE_QUEUE=true` in `.env`
- Run `npm run check-setup` to diagnose

### Queue Not Processing

1. Check Redis is running: `redis-cli ping` (should return `PONG`)
2. Check worker is running: `npm run worker`
3. Check queue size: `redis-cli LLEN token_transfers:queue`

### Messages Stuck

1. Check for expired locks: Worker should auto-recover on startup
2. Manually recover: Restart worker (it recovers expired locks on init)

### High Memory Usage

- Monitor queue size
- If queue grows too large, consider:
  - Adding more workers
  - Optimizing database writes
  - Investigating database performance

---

## Production Considerations

- ✅ Set up monitoring for processing metrics
- ✅ Configure alerts for failures
- ✅ Use connection pooling for database
- ✅ Enable message queue (`USE_QUEUE=true`) for reliability
- ✅ Set up Redis persistence for message durability
- ✅ Consider horizontal scaling for high throughput
- ✅ Implement proper logging and error tracking
- ✅ Regular backups of PostgreSQL database
- ✅ Use environment variable management (AWS Secrets Manager, etc.)
- ✅ Set up log aggregation
- ✅ Configure database backups

### Redis Production Setup

1. **Redis Persistence**: Enable AOF or RDB snapshots
2. **High Availability**: Use Redis Sentinel or Cluster
3. **Monitoring**: Set up alerts for queue size
4. **Scaling**: Run multiple workers for parallel processing
5. **Dead Letter Queue**: Implement for permanently failed messages

---

## Code Quality

The codebase follows best practices for maintainability and quality:

### Shared Utilities (`src/utils.ts`)

Centralized utilities with reusable functions:

- `parseTimestamp()` - Unified timestamp parsing
- `createDateRange()` - Simple date range creation
- `filterByDate()` - Consistent date filtering
- `isPermanentError()` - Error type detection
- `isRateLimit()` - Rate limit detection
- `handleRateLimit()` - Consistent rate limit handling
- `extractAmount()` - Extract amount from transfer
- `extractDecimals()` - Extract decimals from transfer
- `extractAccounts()` - Extract from/to accounts
- `delay()` - Simple delay utility
- `updatePagination()` - Unified pagination logic
- `getBackoffDelay()` - Exponential backoff calculation

### Code Quality Principles

- **DRY (Don't Repeat Yourself)** - Shared utilities eliminate duplication
- **Single Responsibility** - Each function does one thing well
- **KISS (Keep It Simple, Stupid)** - Simple, straightforward code
- **Consistency** - Same patterns throughout the codebase
- **Readability** - Code is self-documenting

### Benefits

1. **Easier to understand** - New developers can quickly grasp the code
2. **Easier to modify** - Changes in one place affect all usages
3. **Less bugs** - Consistent patterns reduce errors
4. **Faster development** - Reusable utilities speed up new features
5. **Better testing** - Pure functions are easier to test

---

## License

MIT

---

## Support

For issues related to:

- **Helius API**: Check [Helius Documentation](https://docs.helius.dev)
- **Solana**: Check [Solana Documentation](https://docs.solana.com)
- **This Project**: Open an issue on GitHub
