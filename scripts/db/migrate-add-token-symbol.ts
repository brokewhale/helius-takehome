/**
 * Migration: Add token_symbol column to token_transfers table
 * This denormalizes the token symbol for faster queries without joins.
 * 
 * Run with: ts-node scripts/db/migrate-add-token-symbol.ts
 */

import 'dotenv/config';
import { query } from '../../src/db';
import logger from '../../src/logger';

async function migrate() {
  try {
    logger.info('🔄 Starting migration: Add token_symbol column to token_transfers...');

    // Check if column already exists
    const checkResult = await query(
      `SELECT column_name 
       FROM information_schema.columns 
       WHERE table_name = 'token_transfers' 
       AND column_name = 'token_symbol'`
    );

    if (checkResult.rows.length > 0) {
      logger.info('✅ token_symbol column already exists, skipping migration');
      return;
    }

    // Add the column
    logger.info('📝 Adding token_symbol column...');
    await query('ALTER TABLE token_transfers ADD COLUMN token_symbol VARCHAR(10)');

    // Backfill existing records with symbol from tokens table
    logger.info('🔄 Backfilling existing records with token symbols...');
    const updateResult = await query(
      `UPDATE token_transfers tt
       SET token_symbol = t.symbol
       FROM tokens t
       WHERE tt.token_mint = t.mint_address
       AND tt.token_symbol IS NULL`
    );

    logger.info({ updated: updateResult.rowCount }, '✅ Backfilled token symbols');

    // Create index for faster queries by symbol
    logger.info('📝 Creating index on token_symbol...');
    await query(
      `CREATE INDEX IF NOT EXISTS idx_transfers_token_symbol 
       ON token_transfers(token_symbol, timestamp DESC)`
    );

    logger.info('✅ Migration completed successfully!');
    logger.info('   - Added token_symbol column to token_transfers');
    logger.info('   - Backfilled existing records');
    logger.info('   - Created index on token_symbol');
  } catch (error: any) {
    logger.error({ err: error }, '❌ Migration failed');
    process.exit(1);
  }
}

migrate()
  .then(() => {
    logger.info('✅ Migration script completed');
    process.exit(0);
  })
  .catch((error) => {
    logger.error({ err: error }, '❌ Migration script failed');
    process.exit(1);
  });

