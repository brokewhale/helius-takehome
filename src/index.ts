import 'dotenv/config';
import * as indexer from './services/indexer';
import * as backfiller from './services/backfiller';
import * as recovery from './services/recovery';
import { config } from './config';
import logger from './logger';

/**
 * Main Application
 * Orchestrates the indexing service, backfiller, and recovery
 */
async function main() {
  // Check command line arguments
  const shouldRecover = process.argv.includes('--recover');
  const shouldBackfill = process.argv.includes('--backfill');
  const backfillAccountIndex = process.argv.findIndex((arg) =>
    arg.startsWith('--backfill-account=')
  );
  const backfillAccount =
    backfillAccountIndex >= 0
      ? process.argv[backfillAccountIndex].split('=')[1]
      : null;

  if (shouldRecover) {
    logger.info('🔄 Running recovery...');
    await recovery.recoverFromFailure();
    return;
  }

  if (backfillAccount) {
    if (!config.enableBackfill) {
      logger.error('❌ Backfill is disabled via ENABLE_BACKFILL feature flag');
      logger.info('💡 Set ENABLE_BACKFILL=true in your .env file to enable');
      process.exit(1);
    }

    logger.info(
      { backfillAccount },
      '📥 Running account-specific backfill (auto fallback between paid/free APIs)'
    );

    await backfiller.initialize();

    // Get days parameter if provided (overrides config)
    const daysIndex = process.argv.findIndex((arg) =>
      arg.startsWith('--days=')
    );
    const days =
      daysIndex >= 0
        ? parseInt(process.argv[daysIndex].split('=')[1]) || undefined
        : undefined;

    await backfiller.backfillAccount(backfillAccount, days);
    await backfiller.shutdown();
    return;
  }

  if (shouldBackfill) {
    if (!config.enableBackfill) {
      logger.error('❌ Backfill is disabled via ENABLE_BACKFILL feature flag');
      logger.info('💡 Set ENABLE_BACKFILL=true in your .env file to enable');
      process.exit(1);
    }

    logger.info('📥 Running backfill (mint-centric approach)...');

    await backfiller.initialize();
    await backfiller.backfillLast30Days();
    await backfiller.shutdown();
    return;
  }

  // Start real-time indexing
  logger.info('🚀 Starting token transfer indexer...');

  try {
    await indexer.initialize();
    logger.info('✅ Indexer initialized, starting stream...');
    await indexer.startStreaming();
    logger.info('✅ Stream started successfully');
  } catch (error: any) {
    logger.error({ err: error }, '❌ Failed to start indexer');
    process.exit(1);
  }

  // Handle graceful shutdown
  process.on('SIGINT', async () => {
    logger.info('🛑 Received SIGINT, shutting down...');
    await indexer.shutdown();
    process.exit(0);
  });

  process.on('SIGTERM', async () => {
    logger.info('🛑 Received SIGTERM, shutting down...');
    await indexer.shutdown();
    process.exit(0);
  });
}

// Run the application
main().catch((error) => {
  logger.error({ err: error }, '❌ Fatal error');
  process.exit(1);
});
