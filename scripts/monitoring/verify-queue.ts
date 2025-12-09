/**
 * Quick script to verify queue and database status
 */

import 'dotenv/config';
import { Client } from 'pg';
import Redis from 'ioredis';

async function verify() {
  console.log('🔍 Verifying system status...\n');

  // Check Redis queue
  try {
    const redis = new Redis(process.env.REDIS_URL || 'redis://localhost:6379');
    const queueSize = await redis.llen('token_transfers:queue');
    const processingKeys = await redis.keys('token_transfers:processing:*');
    
    console.log('📊 Queue Status:');
    console.log(`   Queue size: ${queueSize} messages`);
    console.log(`   Processing: ${processingKeys.length} messages`);
    
    await redis.quit();
  } catch (error: any) {
    console.log(`   ❌ Redis error: ${error.message}`);
  }

  // Check database
  try {
    const client = new Client({
      connectionString: process.env.DATABASE_URL,
    });
    await client.connect();

    const transferCount = await client.query('SELECT COUNT(*) FROM token_transfers');
    const recentTransfers = await client.query(`
      SELECT COUNT(*) 
      FROM token_transfers 
      WHERE timestamp > NOW() - INTERVAL '1 hour'
    `);
    const streamedCount = await client.query(`
      SELECT COUNT(*) 
      FROM token_transfers 
      WHERE data_source = 'streamed'
    `);

    console.log('\n📊 Database Status:');
    console.log(`   Total transfers: ${transferCount.rows[0].count}`);
    console.log(`   Last hour: ${recentTransfers.rows[0].count}`);
    console.log(`   Streamed: ${streamedCount.rows[0].count}`);

    // Show recent transfers
    const recent = await client.query(`
      SELECT signature, token_mint, timestamp, data_source
      FROM token_transfers
      ORDER BY timestamp DESC
      LIMIT 5
    `);

    if (recent.rows.length > 0) {
      console.log('\n📄 Recent Transfers:');
      recent.rows.forEach((row, i) => {
        console.log(`   ${i + 1}. ${row.signature.substring(0, 16)}... | ${row.token_mint.substring(0, 8)}... | ${row.timestamp} | ${row.data_source}`);
      });
    }

    await client.end();
  } catch (error: any) {
    console.log(`   ❌ Database error: ${error.message}`);
  }

  console.log('\n✅ Verification complete!');
}

verify().catch(console.error);

