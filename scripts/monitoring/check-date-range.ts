/**
 * Check date range of backfilled data
 * Run with: ts-node check-date-range.ts
 */

import 'dotenv/config';
import { Client } from 'pg';

async function checkDateRange() {
  const dbUrl = process.env.DATABASE_URL;
  
  if (!dbUrl) {
    console.error('❌ DATABASE_URL not set');
    process.exit(1);
  }

  const client = new Client({
    connectionString: dbUrl,
  });

  try {
    await client.connect();
    console.log('✅ Connected to database\n');

    // Check backfilled data date distribution
    const dateDistribution = await client.query(`
      SELECT 
        DATE(timestamp) as date,
        COUNT(*) as count
      FROM token_transfers
      WHERE data_source = 'backfilled'
      GROUP BY DATE(timestamp)
      ORDER BY date DESC
      LIMIT 10
    `);
    
    console.log('📅 Backfilled Data by Date (last 10 days):');
    dateDistribution.rows.forEach(row => {
      console.log(`   ${row.date}: ${row.count} transfers`);
    });
    console.log();

    // Check oldest vs newest
    const range = await client.query(`
      SELECT 
        MIN(timestamp) as oldest,
        MAX(timestamp) as newest,
        COUNT(*) as total
      FROM token_transfers
      WHERE data_source = 'backfilled'
    `);
    
    const oldest = new Date(range.rows[0].oldest);
    const newest = new Date(range.rows[0].newest);
    const daysDiff = Math.floor((newest.getTime() - oldest.getTime()) / (1000 * 60 * 60 * 24));
    
    console.log('📊 Backfilled Data Summary:');
    console.log(`   Total transfers: ${range.rows[0].total}`);
    console.log(`   Oldest: ${oldest.toISOString()}`);
    console.log(`   Newest: ${newest.toISOString()}`);
    console.log(`   Date range: ${daysDiff} days\n`);

    // Check what was requested vs what we got
    const now = new Date();
    const thirtyDaysAgo = new Date();
    thirtyDaysAgo.setDate(thirtyDaysAgo.getDate() - 30);
    
    console.log('⚠️  Expected vs Actual:');
    console.log(`   Requested range: ${thirtyDaysAgo.toISOString()} to ${now.toISOString()} (30 days)`);
    console.log(`   Actual range: ${oldest.toISOString()} to ${newest.toISOString()} (${daysDiff} days)`);
    console.log(`   Missing: ${Math.floor((oldest.getTime() - thirtyDaysAgo.getTime()) / (1000 * 60 * 60 * 24))} days of historical data\n`);
    
    console.log('💡 Explanation:');
    console.log('   The Helius Enhanced Transactions API (free plan) only returns');
    console.log('   recent transactions (typically 4-7 days), not deep historical data.');
    console.log('   To get 30 days of history, you would need:');
    console.log('   1. Paid Helius plan with getTransactionsForAddress RPC');
    console.log('   2. Or run backfills daily to accumulate historical data over time');

  } catch (error: any) {
    console.error('❌ Error:', error.message);
  } finally {
    await client.end();
  }
}

checkDateRange();

