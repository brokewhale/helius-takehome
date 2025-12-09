/**
 * Migration: Increase checkpoints.service column size from VARCHAR(50) to VARCHAR(200)
 * This fixes the "value too long for type character varying(50)" error when saving
 * backfill checkpoints with long identifiers (e.g., token mint addresses).
 * 
 * Run with: ts-node scripts/db/migrate-checkpoint-service-size.ts
 */

import 'dotenv/config';
import { query } from '../../src/db';
import logger from '../../src/logger';

async function migrate() {
  try {
    logger.info('🔄 Starting migration: Increase checkpoints.service column size...');

    // Check current column size
    const checkResult = await query(
      `SELECT character_maximum_length 
       FROM information_schema.columns 
       WHERE table_name = 'checkpoints' 
       AND column_name = 'service'`
    );

    if (checkResult.rows.length === 0) {
      logger.warn('⚠️  checkpoints table does not exist, skipping migration');
      return;
    }

    const currentSize = checkResult.rows[0].character_maximum_length;
    logger.info({ currentSize }, '📊 Current service column size');

    if (currentSize && currentSize >= 200) {
      logger.info('✅ Column size is already >= 200, no migration needed');
      return;
    }

    // Alter the column
    await query('ALTER TABLE checkpoints ALTER COLUMN service TYPE VARCHAR(200)');

    logger.info('✅ Migration completed successfully!');
    logger.info('   checkpoints.service column is now VARCHAR(200)');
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

