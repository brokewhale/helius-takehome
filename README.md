# Solana Token Transfer Indexer

Production-ready TypeScript application for indexing token transfers on Solana using Helius services. Handles real-time streaming, failure recovery, and historical backfilling.

![Architecture Diagram](./image.png)

## Features

- ✅ Real-time streaming via Helius Enhanced Transactions API (polling)
- ✅ Historical backfilling with automatic API fallback
- ✅ Failure recovery with checkpointing
- ✅ Message queue (Redis) with automatic fallback to direct DB writes
- ✅ Idempotent processing (no duplicates)
- ✅ PostgreSQL storage with optimized indexes

## Prerequisites

- Node.js 18+ and npm
- PostgreSQL 12+
- Redis (optional, recommended for production)
- Helius API key ([Get one here](https://dashboard.helius.dev))

## Quick Start

### 1. Install Dependencies

```bash
npm install
```

### 2. Set Up Database

**Using Docker:**

```bash
# PostgreSQL
docker run --name solana-postgres \
  -e POSTGRES_PASSWORD=password \
  -e POSTGRES_DB=solana_index \
  -p 5432:5432 \
  -d postgres:15

# Redis (optional)
docker run --name redis -p 6379:6379 -d redis:7-alpine

# Setup schema
export DATABASE_URL="postgresql://postgres:password@localhost:5432/solana_index"
npm run setup-db
```

**Using Local PostgreSQL:**

```bash
createdb solana_index
psql -d solana_index -f database/schema.sql
```

### 3. Configure Environment

Create `.env` file:

```env
HELIUS_API_KEY=your-api-key-here
DATABASE_URL=postgresql://postgres:password@localhost:5432/solana_index
REDIS_URL=redis://localhost:6379
USE_QUEUE=true
```

### 4. Verify Setup

```bash
npm run check-setup
```

### 5. Run

**Real-time indexing:**

```bash
npm start              # Indexer
npm run worker         # Worker (if USE_QUEUE=true)
```

**Backfill historical data:**

```bash
npm run backfill       # Last 30 days
```

**Recovery (if needed):**

```bash
npm run recover
```

## Architecture

**Queue Mode (USE_QUEUE=true):**

```
Helius API → Indexer → Redis Queue → Worker → PostgreSQL
```

**Direct Mode (USE_QUEUE=false or Redis down):**

```
Helius API → Indexer → PostgreSQL
```

**Failure Recovery:**

- Redis down → Automatic fallback to direct DB writes
- Database down → Queue buffers (with queue enabled)
- Worker crash → Lock expires, message retries
- Process crash → Resumes from checkpoint

## Configuration

Key environment variables:

```env
HELIUS_API_KEY=your-key
DATABASE_URL=postgresql://...
REDIS_URL=redis://...
USE_QUEUE=true                    # Enable Redis queue
POLL_INTERVAL_MS=10000            # Polling interval
CHECKPOINT_INTERVAL=100           # Checkpoint frequency
NETWORK=devnet                    # or 'mainnet'
```

## Available Scripts

- `npm start` - Start indexer
- `npm run worker` - Start queue worker
- `npm run backfill` - Backfill last 30 days
- `npm run recover` - Recover missing data
- `npm run setup-db` - Setup database schema
- `npm run check-setup` - Verify setup

## Troubleshooting

**Database connection failed:**

- Check PostgreSQL is running: `pg_isready`
- Verify `DATABASE_URL` format

**Redis unavailable:**

- System automatically falls back to direct DB writes
- Check Redis: `redis-cli ping`

**Rate limiting:**

- Increase delays in backfiller
- Consider upgrading Helius plan

**Missing transactions:**

- Run `npm run recover`
- Check checkpoint is being saved

## Production Notes

- Enable `USE_QUEUE=true` for reliability
- Set up monitoring (queue size, checkpoint lag, error rates)
- Use connection pooling for database
- Configure Redis persistence
- Set up alerts for failures

---

For detailed documentation, see `submission.md`.
