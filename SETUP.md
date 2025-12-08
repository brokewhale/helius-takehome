# Quick Setup Guide

Follow these steps to get the Solana Token Transfer Indexer running:

## Step 1: Install Dependencies

```bash
npm install
```

## Step 2: Set Up PostgreSQL Database

### Option A: Using Docker (Recommended for testing)

```bash
# Start PostgreSQL container
docker run --name solana-postgres \
  -e POSTGRES_PASSWORD=password \
  -e POSTGRES_DB=solana_index \
  -p 5432:5432 \
  -d postgres:15

# Wait a few seconds for PostgreSQL to start, then set up schema
# Method 1: Using Docker's psql (if you have Docker)
docker exec -i solana-postgres psql -U postgres -d solana_index < schema.sql

# Method 2: Using Node.js setup script (no psql needed)
export DATABASE_URL="postgresql://postgres:password@localhost:5432/solana_index"
npm run setup-db
```

### Option B: Local PostgreSQL Installation

```bash
# Create database
createdb solana_index

# Run schema (if you have psql installed)
psql -d solana_index -f schema.sql

# OR use the Node.js setup script (no psql needed)
export DATABASE_URL="postgresql://postgres:password@localhost:5432/solana_index"
npm run setup-db
```

### Option C: Using Node.js Setup Script (No psql Required)

If you don't have `psql` installed, you can use the Node.js setup script:

```bash
# 1. Make sure PostgreSQL is running (Docker or local)
# 2. Set DATABASE_URL environment variable
export DATABASE_URL="postgresql://postgres:password@localhost:5432/solana_index"

# 3. Run the setup script
npm run setup-db
```

This will automatically create all tables, indexes, and insert initial token data.

## Step 3: Get Helius API Key

1. Go to [Helius Dashboard](https://dashboard.helius.dev)
2. Sign up or log in
3. Create a new API key
4. Copy the API key

## Step 4: Configure Environment

Create a `.env` file in the project root:

```bash
cp env.example .env
```

Edit `.env` and add your credentials:

```env
HELIUS_API_KEY=your-actual-api-key-here
DATABASE_URL=postgresql://postgres:password@localhost:5432/solana_index
```

## Step 5: Test Connections

Verify everything is set up correctly:

```bash
npm test
```

This will check:

- ✅ Database connection
- ✅ Helius API connection
- ✅ Database schema

## Step 6: Run the Application

### Backfill Historical Data (One-time)

```bash
npm run backfill
```

This fetches the last 30 days of token transfers. It may take a while depending on volume.

### Start Real-time Indexing

```bash
npm start
```

This starts streaming token transfers in real-time. Press `Ctrl+C` to stop.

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

- Make sure you ran `schema.sql` against the correct database
- Check database user has CREATE TABLE permissions
- Verify tables don't already exist (drop them first if needed)

## Next Steps

Once running, you can query the database:

```sql
-- Connect to database
psql $DATABASE_URL

-- View recent transfers
SELECT * FROM token_transfers ORDER BY timestamp DESC LIMIT 10;

-- Count transfers by token
SELECT t.symbol, COUNT(*)
FROM token_transfers tt
JOIN tokens t ON tt.token_mint = t.mint_address
GROUP BY t.symbol;
```

## Production Deployment

For production:

1. Use environment variable management (AWS Secrets Manager, etc.)
2. Set up monitoring and alerting
3. Configure connection pooling
4. Enable database backups
5. Set up log aggregation
