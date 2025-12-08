-- Token Transfer Index Database Schema
-- Run this script to set up your PostgreSQL database

-- Token metadata table
CREATE TABLE IF NOT EXISTS tokens (
    mint_address VARCHAR(44) PRIMARY KEY,
    symbol VARCHAR(10),
    name VARCHAR(100),
    decimals SMALLINT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Insert some common tokens
INSERT INTO tokens (mint_address, symbol, name, decimals) VALUES
    ('EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v', 'USDC', 'USD Coin', 6)
ON CONFLICT (mint_address) DO NOTHING;

INSERT INTO tokens (mint_address, symbol, name, decimals) VALUES
    ('Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB', 'USDT', 'Tether USD', 6)
ON CONFLICT (mint_address) DO NOTHING;

INSERT INTO tokens (mint_address, symbol, name, decimals) VALUES
    ('So11111111111111111111111111111111111111112', 'SOL', 'Wrapped SOL', 9)
ON CONFLICT (mint_address) DO NOTHING;

-- Token transfers table
-- Note: For production, consider partitioning by timestamp for better performance
CREATE TABLE IF NOT EXISTS token_transfers (
    id BIGSERIAL,
    signature VARCHAR(88) UNIQUE NOT NULL,
    slot BIGINT NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    token_mint VARCHAR(44) NOT NULL REFERENCES tokens(mint_address),
    from_account VARCHAR(44) NOT NULL,
    to_account VARCHAR(44) NOT NULL,
    amount NUMERIC(36, 9) NOT NULL,
    decimals SMALLINT NOT NULL,
    fee NUMERIC(20, 9),
    data_source VARCHAR(20) NOT NULL DEFAULT 'streamed', -- 'streamed' or 'backfilled'
    metadata JSONB,
    PRIMARY KEY (id, signature)
);

-- Indexes for common queries
CREATE INDEX IF NOT EXISTS idx_transfers_token_timestamp 
    ON token_transfers(token_mint, timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_transfers_from_account 
    ON token_transfers(from_account, timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_transfers_to_account 
    ON token_transfers(to_account, timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_transfers_signature 
    ON token_transfers(signature);

CREATE INDEX IF NOT EXISTS idx_transfers_timestamp 
    ON token_transfers(timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_transfers_data_source 
    ON token_transfers(data_source, timestamp DESC);

-- Checkpoint table for recovery
CREATE TABLE IF NOT EXISTS checkpoints (
    service VARCHAR(50) PRIMARY KEY,
    slot BIGINT NOT NULL,
    timestamp TIMESTAMP NOT NULL
);

-- Migration: Add data_source column if it doesn't exist (for existing databases)
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns 
        WHERE table_name = 'token_transfers' AND column_name = 'data_source'
    ) THEN
        ALTER TABLE token_transfers ADD COLUMN data_source VARCHAR(20) NOT NULL DEFAULT 'streamed';
        CREATE INDEX IF NOT EXISTS idx_transfers_data_source 
            ON token_transfers(data_source, timestamp DESC);
    END IF;
END $$;

-- Function to automatically create monthly partitions (optional, for large-scale deployments)
-- Uncomment if you want automatic partitioning
/*
CREATE OR REPLACE FUNCTION create_monthly_partition()
RETURNS void AS $$
DECLARE
    next_month DATE;
    partition_name TEXT;
BEGIN
    next_month := DATE_TRUNC('month', CURRENT_DATE) + INTERVAL '1 month';
    partition_name := 'token_transfers_' || TO_CHAR(next_month, 'YYYY_MM');
    
    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS %I PARTITION OF token_transfers
         FOR VALUES FROM (%L) TO (%L)',
        partition_name,
        next_month,
        next_month + INTERVAL '1 month'
    );
END;
$$ LANGUAGE plpgsql;
*/

-- Grant permissions (adjust as needed for your setup)
-- GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO your_user;
-- GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO your_user;

