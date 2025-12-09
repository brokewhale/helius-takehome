/**
 * Diagnostic script to check system setup
 */

import 'dotenv/config';
import { Client } from 'pg';
import Redis from 'ioredis';
import axios from 'axios';
import { config } from '../../src/config';

async function checkSetup() {
  console.log('Checking system setup...\n');

  // Check environment variables
  console.log('Environment Variables:');
  console.log(
    `   HELIUS_API_KEY: ${process.env.HELIUS_API_KEY ? 'Set' : 'Missing'}`
  );
  console.log(
    `   DATABASE_URL: ${process.env.DATABASE_URL ? 'Set' : 'Missing'}`
  );
  console.log(
    `   REDIS_URL: ${process.env.REDIS_URL || 'redis://localhost:6379'}`
  );
  console.log(`   USE_QUEUE: ${process.env.USE_QUEUE || 'false'}\n`);

  // Check database
  console.log('Database Connection:');
  try {
    const dbClient = new Client({
      connectionString: process.env.DATABASE_URL,
    });
    await dbClient.connect();
    console.log('   Connected');

    // Check tables
    const tables = await dbClient.query(`
      SELECT table_name 
      FROM information_schema.tables 
      WHERE table_schema = 'public' 
      ORDER BY table_name
    `);
    console.log(
      `   Tables: ${tables.rows.map((r) => r.table_name).join(', ')}`
    );

    // Check row counts
    const transferCount = await dbClient.query(
      'SELECT COUNT(*) FROM token_transfers'
    );
    const checkpointCount = await dbClient.query(
      'SELECT COUNT(*) FROM checkpoints'
    );
    console.log(`   token_transfers: ${transferCount.rows[0].count} rows`);
    console.log(`   checkpoints: ${checkpointCount.rows[0].count} rows`);

    await dbClient.end();
  } catch (error: any) {
    console.log(`   Error: ${error.message}`);
  }

  // Check Redis
  console.log('\nRedis Connection:');
  try {
    const redis = new Redis(process.env.REDIS_URL || 'redis://localhost:6379', {
      maxRetriesPerRequest: 1,
      connectTimeout: 2000,
    });

    await redis.ping();
    console.log('   Connected');

    // Check queue size
    const queueSize = await redis.llen('token_transfers:queue');
    const processingKeys = await redis.keys('token_transfers:processing:*');
    console.log(`   Queue size: ${queueSize} messages`);
    console.log(`   Processing: ${processingKeys.length} messages`);

    await redis.quit();
  } catch (error: any) {
    console.log(`   Error: ${error.message}`);
    console.log('   Make sure Redis is running: redis-cli ping');
  }

  // Check Helius API
  console.log('\nHelius API:');
  try {
    const response = await axios.post(
      `${config.rpcUrl}/?api-key=${process.env.HELIUS_API_KEY}`,
      {
        jsonrpc: '2.0',
        id: 1,
        method: 'getSlot',
      },
      { timeout: 5000 }
    );
    console.log(`   Connected - Current slot: ${response.data.result}`);
  } catch (error: any) {
    console.log(`   Error: ${error.message}`);
  }

  // Test transaction fetch
  console.log('\nTesting Transaction Fetch:');
  try {
    const tokenMint = config.majorTokenMints[0]; // Use first token from config
    const response = await axios.get(
      `${config.apiBaseUrl}/addresses/${tokenMint}/transactions`,
      {
        params: {
          'api-key': process.env.HELIUS_API_KEY,
          type: 'TRANSFER',
          limit: 10,
        },
        timeout: 10000,
      }
    );

    const transactions = Array.isArray(response.data)
      ? response.data
      : response.data?.transactions || [];
    console.log(`   Fetched ${transactions.length} transactions`);
    if (transactions.length > 0) {
      const tx = transactions[0];
      console.log(
        `   Sample transaction: ${tx.signature?.substring(0, 16)}...`
      );
      console.log(`   Token transfers: ${tx.tokenTransfers?.length || 0}`);
      console.log(`   Slot: ${tx.slot}`);
    }
  } catch (error: any) {
    console.log(`   Error: ${error.message}`);
  }

  console.log('\nSetup check complete!');
}

checkSetup().catch((error) => {
  console.error('Fatal error:', error);
  process.exit(1);
});
