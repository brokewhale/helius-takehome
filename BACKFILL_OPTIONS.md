# Backfilling Guide

This document explains how backfilling works and the automatic fallback mechanism.

## Table Structure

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

---

## Automatic API Fallback

The backfiller **automatically** tries the best available API method:

### 1. First Attempt: `getTransactionsForAddress` RPC (Paid Plan)

**Automatically tries this first** because it offers:
- ✅ Time-based filtering at API level
- ✅ Status filtering (succeeded/failed)
- ✅ Chronological sorting
- ✅ Full transaction data in one call
- ✅ Better pagination with `paginationToken`

**Requirements:**
- Developer plan or higher (100 credits per request)
- See: https://www.helius.dev/docs/rpc/gettransactionsforaddress

### 2. Automatic Fallback: Enhanced Transactions API (Free Plan)

**If `getTransactionsForAddress` fails** (after retries), the system **automatically falls back** to:
- Enhanced Transactions API (`/v0/addresses/{address}/transactions`)
- Works with free Helius plan
- Filters by date in code (API doesn't support `until` parameter)

**Fallback Triggers:**
- Method not available (requires paid plan)
- 403 Forbidden errors
- 401 Unauthorized errors
- Persistent errors after 3 retries

---

## Usage

### Account-Specific Backfilling

```bash
# Backfill last 30 days for a specific account
npm start -- --backfill-account=YOUR_ADDRESS

# Backfill last 7 days
npm start -- --backfill-account=YOUR_ADDRESS --days=7
```

**What happens:**
1. System tries `getTransactionsForAddress` RPC (if you have paid plan)
2. If that fails, automatically falls back to Enhanced Transactions API
3. All data stored in `token_transfers` with `data_source = 'backfilled'`

### Mint-Centric Backfilling

```bash
# Backfill last 30 days for all major tokens
npm run backfill
```

---

## How It Works

### Automatic Fallback Flow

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

### Retry Logic

- **Max retries:** 3 attempts
- **Backoff:** Exponential (1s, 2s, 4s)
- **Permanent errors:** Immediately fallback (403, 401, method not available)
- **Temporary errors:** Retry with backoff

---

## Example Output

### With Paid Plan (getTransactionsForAddress works):
```
📥 Running account-specific backfill for: NcLasxSu3sq921FhBniNniiQVzjSVcQk56nB26WTqG7
  💡 Will automatically try getTransactionsForAddress first, fallback to Enhanced API if needed
✅ Database connected for backfilling
📅 Backfilling account NcLasxSu3sq921FhBniNniiQVzjSVcQk56nB26WTqG7
  🔷 Trying getTransactionsForAddress RPC (paid plan feature)...
    📄 Got 100 transactions
    📄 Got 95 transactions
  ✅ Backfill completed: 195 token transfers stored (marked as 'backfilled')
```

### With Free Plan (automatic fallback):
```
📥 Running account-specific backfill for: NcLasxSu3sq921FhBniNniiQVzjSVcQk56nB26WTqG7
  💡 Will automatically try getTransactionsForAddress first, fallback to Enhanced API if needed
✅ Database connected for backfilling
📅 Backfilling account NcLasxSu3sq921FhBniNniiQVzjSVcQk56nB26WTqG7
  🔷 Trying getTransactionsForAddress RPC (paid plan feature)...
  ⚠️  getTransactionsForAddress not available or failed after 1 attempts
  🔄 Falling back to Enhanced Transactions API (free plan compatible)...
  🔷 Using Enhanced Transactions API (free plan compatible)
    📄 Got 96 transactions
    ✅ Filtered: 96 of 96 in date range
  ✅ Backfill completed: 96 token transfers stored (marked as 'backfilled')
```

---

## Benefits

1. **No Configuration Needed** - System automatically uses the best available method
2. **Works on Free Plan** - Automatically falls back to free plan compatible API
3. **Works on Paid Plan** - Automatically uses premium features when available
4. **Resilient** - Handles errors gracefully with automatic fallback
5. **Simple** - No flags or configuration needed

---

## Data Storage

All backfilled data is stored in the same `token_transfers` table with:
- `data_source = 'backfilled'` to distinguish from streamed data
- Same schema as streamed data
- Easy to query and combine with streamed data
