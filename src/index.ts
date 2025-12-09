import 'dotenv/config';
import { TokenTransferIndexer } from './services/indexer';
import { HistoricalBackfiller } from './services/backfiller';
import { RecoveryService } from './services/recovery';
import { IndexerConfig } from './types';

/**
 * Main Application
 * Orchestrates the indexing service, backfiller, and recovery
 */
async function main() {
  // Configuration from environment variables
  const heliusApiKey = process.env.HELIUS_API_KEY;
  const dbConnectionString = process.env.DATABASE_URL;

  if (!heliusApiKey) {
    console.error('❌ HELIUS_API_KEY environment variable is required');
    process.exit(1);
  }

  if (!dbConnectionString) {
    console.error('❌ DATABASE_URL environment variable is required');
    process.exit(1);
  }

  const config: IndexerConfig = {
    heliusApiKey,
    dbConnectionString,
    majorTokenMints: [
      'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v', // USDC
      'Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB', // USDT
      'So11111111111111111111111111111111111111112', // SOL (Wrapped)
      // Add more major tokens as needed
    ],
    checkpointInterval: 100, // Save checkpoint every 100 events
    useQueue: process.env.USE_QUEUE === 'true', // Enable queue if env var is set
    redisUrl: process.env.REDIS_URL,
  };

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
    console.log('🔄 Running recovery...');
    const recovery = new RecoveryService(
      config.dbConnectionString,
      config.heliusApiKey,
      config.majorTokenMints
    );
    await recovery.recoverFromFailure();
    return;
  }

  if (backfillAccount) {
    console.log(`📥 Running account-specific backfill for: ${backfillAccount}`);
    console.log(
      '  💡 Will automatically try getTransactionsForAddress first, fallback to Enhanced API if needed'
    );

    const backfiller = new HistoricalBackfiller(
      config.dbConnectionString,
      config.heliusApiKey,
      config.majorTokenMints
    );
    await backfiller.initialize();

    // Get days parameter if provided
    const daysIndex = process.argv.findIndex((arg) =>
      arg.startsWith('--days=')
    );
    const days =
      daysIndex >= 0
        ? parseInt(process.argv[daysIndex].split('=')[1]) || 30
        : 30;

    await backfiller.backfillAccount(backfillAccount, days);
    await backfiller.shutdown();
    return;
  }

  if (shouldBackfill) {
    console.log('📥 Running backfill (mint-centric approach)...');

    const backfiller = new HistoricalBackfiller(
      config.dbConnectionString,
      config.heliusApiKey,
      config.majorTokenMints
    );
    await backfiller.initialize();
    await backfiller.backfillLast30Days();
    await backfiller.shutdown();
    return;
  }

  // Start real-time indexing
  console.log('🚀 Starting token transfer indexer...');
  const indexer = new TokenTransferIndexer(config);

  try {
    await indexer.initialize();
    console.log('✅ Indexer initialized, starting stream...');
    await indexer.startStreaming();
    console.log('✅ Stream started successfully');
  } catch (error: any) {
    console.error('❌ Failed to start indexer:', error.message);
    console.error('   Stack:', error.stack);
    process.exit(1);
  }

  // Handle graceful shutdown
  process.on('SIGINT', async () => {
    console.log('\n🛑 Received SIGINT, shutting down...');
    await indexer.shutdown();
    process.exit(0);
  });

  process.on('SIGTERM', async () => {
    console.log('\n🛑 Received SIGTERM, shutting down...');
    await indexer.shutdown();
    process.exit(0);
  });
}

// Run the application
main().catch((error) => {
  console.error('❌ Fatal error:', error);
  process.exit(1);
});
