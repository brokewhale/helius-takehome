# API Limitations & Historical Data

## Issue: Limited Historical Data on Free Plan

When running backfills, you may notice that **only recent data (4-7 days) is available**, even when requesting 30 days of history.

### What's Happening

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
- ❌ Requires Developer plan or higher (100 credits per request)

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

### Current Data Status

Based on your database:

- **Backfilled data**: Dec 4-8, 2025 (4 days)
- **Requested**: Nov 8 - Dec 8, 2025 (30 days)
- **Missing**: 25 days of historical data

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

