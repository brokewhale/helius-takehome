# Solana Token Transfer Indexer

A production-ready TypeScript application for indexing token transfers on Solana using Helius services. This solution addresses real-time streaming, failure recovery, and historical data backfilling.

## Features

- ✅ **Real-time streaming** of token transfers via Helius Enhanced WebSockets
- ✅ **Historical backfilling** using Helius Enhanced Transactions API
- ✅ **Failure recovery** with checkpointing and automatic reconnection
- ✅ **Idempotent processing** to prevent duplicate entries
- ✅ **Rate limiting** to respect API limits
- ✅ **PostgreSQL storage** with optimized indexes

## Prerequisites

- Node.js 18+ and npm
- PostgreSQL 12+ database
- Helius API key ([Get one here](https://dashboard.helius.dev))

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

# Set up schema (choose one method):
# Method 1: Using Docker's psql
docker exec -i solana-postgres psql -U postgres -d solana_index < schema.sql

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
psql -d solana_index -f schema.sql

# Method 2: Using Node.js script (no psql needed)
export DATABASE_URL="postgresql://postgres:password@localhost:5432/solana_index"
npm run setup-db
```

### 3. Configure Environment

Copy the example environment file and fill in your credentials:

```bash
cp .env.example .env
```

Edit `.env` and add your:
- `HELIUS_API_KEY`: Your Helius API key
- `DATABASE_URL`: PostgreSQL connection string

### 4. Run the Application

#### Option A: Backfill Historical Data (One-time)

```bash
npm run backfill
```

This will fetch the last 30 days of token transfer data for major tokens (USDC, USDT, SOL).

#### Option B: Start Real-time Indexing

```bash
npm start
```

This will start streaming token transfers in real-time and storing them in your database.

#### Option C: Backfill for Specific Account

```bash
# Backfill last 30 days for a specific account
npm run backfill-account -- --backfill-account=ACCOUNT_ADDRESS

# Backfill last 7 days for a specific account
npm run backfill-account -- --backfill-account=ACCOUNT_ADDRESS --days=7
```

This uses the recommended pattern:
1. `getTransactionsForAddress` to get signatures
2. `/v0/transactions` to get enhanced transaction data
3. Extract `tokenTransfers` and store in database

#### Option C: Recovery Mode

If the service was interrupted, run recovery:

```bash
npm run recover
```

## Project Structure

```
.
├── src/
│   ├── index.ts          # Main entry point
│   ├── indexer.ts        # Real-time streaming service
│   ├── backfiller.ts     # Historical data backfiller
│   ├── recovery.ts       # Failure recovery service
│   └── types.ts          # TypeScript type definitions
├── schema.sql            # Database schema
├── package.json          # Dependencies and scripts
├── tsconfig.json         # TypeScript configuration
└── README.md             # This file
```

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

## Configuration

### Major Token Mints

Edit `src/index.ts` to add or remove tokens to track:

```typescript
majorTokenMints: [
  'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v', // USDC
  'Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB', // USDT
  // Add more tokens here
],
```

### Checkpoint Interval

Adjust how often checkpoints are saved:

```typescript
checkpointInterval: 100, // Save checkpoint every 100 events
```

## Development

### Build TypeScript

```bash
npm run build
```

### Development Mode (with watch)

```bash
npm run dev
```

## Troubleshooting

### WebSocket Connection Issues

- Verify your Helius API key is valid
- Check network connectivity
- Review Helius service status

### Database Connection Errors

- Verify `DATABASE_URL` is correct
- Ensure PostgreSQL is running
- Check user permissions

### Rate Limiting

If you encounter rate limiting:
- Increase delays in `backfiller.ts`
- Process fewer tokens concurrently
- Consider upgrading your Helius plan

### Missing Transactions

- Run recovery: `npm run recover`
- Check checkpoint is being saved
- Verify transaction parsing logic

## Architecture

The application consists of three main components:

1. **Indexer**: Real-time streaming via WebSockets
2. **Backfiller**: Historical data retrieval via REST API
3. **Recovery**: Gap detection and replay

All components share the same database schema and use checkpointing for reliability.

## Production Considerations

- Set up monitoring for processing metrics
- Configure alerts for failures
- Use connection pooling for database
- Consider horizontal scaling for high throughput
- Implement proper logging and error tracking

## License

MIT

## Support

For issues related to:
- **Helius API**: Check [Helius Documentation](https://docs.helius.dev)
- **Solana**: Check [Solana Documentation](https://docs.solana.com)
- **This Project**: Open an issue on GitHub

