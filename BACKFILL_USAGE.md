# Backfilling Usage Guide

This document explains the two backfilling approaches implemented.

## Approach 1: Account-Specific Backfilling

Backfill token transfers for a specific account address using the recommended pattern:

1. **Use `getTransactionsForAddress`** to get a batch of signatures
2. **Pass those signatures to `/v0/transactions`** to get enhanced transaction data
3. **Read the `tokenTransfers` array** and write to database

### Usage

```bash
# Backfill last 30 days for a specific account
npm start -- --backfill-account=ACCOUNT_ADDRESS

# Backfill last 7 days for a specific account
npm start -- --backfill-account=ACCOUNT_ADDRESS --days=7

# Example with a real account
npm start -- --backfill-account=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v --days=30
```

### What It Does

- Fetches transaction signatures for the account using `getTransactionsForAddress`
- Gets enhanced transaction details via `/v0/transactions` endpoint
- Extracts `tokenTransfers` from the response
- Filters for your major tokens (USDC, USDT, SOL)
- Stores transfers with idempotent writes (no duplicates)

## Approach 2: Mint-Centric Backfilling (Default)

Backfill transfers for token mints using the mint-centric approach:

1. **For each mint**, fetch token accounts associated with that mint
2. **For each token account**, call `getTransactionsForAddress` to page through history
3. **Pass signatures to `/v0/transactions`** and extract `tokenTransfers` matching the mint
4. **Normalize and insert** with idempotent writes

### Usage

```bash
# Backfill last 30 days for all major tokens (mint-centric)
npm run backfill
```

### What It Does

- For each major token mint (USDC, USDT, SOL):
  1. Fetches all token accounts that hold that token
  2. Processes top 100 accounts (configurable)
  3. For each account, gets transaction history
  4. Extracts token transfers matching the mint
  5. Stores in database with deduplication

## Comparison

| Feature | Account-Specific | Mint-Centric |
|---------|------------------|--------------|
| **Use Case** | Single account analysis | Comprehensive token history |
| **Scope** | One account | All accounts holding the token |
| **Data Volume** | Limited to account | Can be very large |
| **Speed** | Fast | Slower (processes many accounts) |
| **Best For** | Wallet analysis, specific addresses | General token transfer history |

## Examples

### Example 1: Backfill a Major Exchange Wallet

```bash
# Binance USDC hot wallet (example)
npm start -- --backfill-account=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v --days=30
```

### Example 2: Backfill All Major Tokens

```bash
# Uses mint-centric approach
npm run backfill
```

## Notes

- Both approaches use idempotent writes (safe to run multiple times)
- Rate limiting is built-in to respect API limits
- Date filtering ensures only transactions in the specified range are stored
- The mint-centric approach processes top 100 accounts by default (can be adjusted in code)

## Troubleshooting

If you see errors:
- **"No token accounts found"**: The mint might not have many holders, or RPC call failed
- **Rate limiting**: The script will automatically wait and retry
- **Empty results**: Check that the account/mint has transaction history in the date range

