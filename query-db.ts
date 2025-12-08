/**
 * Simple database query script
 * Run with: ts-node query-db.ts
 */

import 'dotenv/config';
import { Client } from 'pg';

async function queryDatabase() {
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

    // Total count
    const total = await client.query('SELECT COUNT(*) as count FROM token_transfers');
    console.log(`📊 Total Transfers: ${total.rows[0].count}\n`);

    // By data source
    const bySource = await client.query(`
      SELECT 
        data_source,
        COUNT(*) as count,
        MIN(timestamp) as earliest,
        MAX(timestamp) as latest
      FROM token_transfers
      GROUP BY data_source
      ORDER BY count DESC
    `);
    console.log('📦 By Data Source:');
    bySource.rows.forEach(row => {
      console.log(`   ${row.data_source}: ${row.count} transfers`);
      console.log(`      From: ${row.earliest} to ${row.latest}`);
    });
    console.log();

    // Date range
    const dateRange = await client.query(
      'SELECT MIN(timestamp) as oldest, MAX(timestamp) as newest FROM token_transfers'
    );
    console.log('📅 Date Range:');
    console.log(`   Oldest: ${dateRange.rows[0].oldest}`);
    console.log(`   Newest: ${dateRange.rows[0].newest}\n`);

    // By token
    const byToken = await client.query(`
      SELECT 
        t.symbol,
        COUNT(*) as count,
        MIN(tt.timestamp) as earliest,
        MAX(tt.timestamp) as latest
      FROM token_transfers tt
      JOIN tokens t ON tt.token_mint = t.mint_address
      GROUP BY t.symbol
      ORDER BY count DESC
    `);
    console.log('🪙 By Token:');
    byToken.rows.forEach(row => {
      console.log(`   ${row.symbol}: ${row.count} transfers`);
      console.log(`      From: ${row.earliest} to ${row.latest}`);
    });
    console.log();

    // Sample transfers
    const samples = await client.query(`
      SELECT 
        tt.signature,
        tt.timestamp,
        t.symbol,
        tt.amount,
        tt.data_source,
        LEFT(tt.from_account, 8) || '...' as from_account,
        LEFT(tt.to_account, 8) || '...' as to_account
      FROM token_transfers tt
      JOIN tokens t ON tt.token_mint = t.mint_address
      ORDER BY tt.timestamp DESC
      LIMIT 10
    `);
    console.log('📋 Recent Transfers (last 10):');
    samples.rows.forEach(row => {
      console.log(`   ${row.timestamp} | ${row.data_source} | ${row.symbol} | ${row.amount} | ${row.from_account} → ${row.to_account}`);
    });

  } catch (error: any) {
    console.error('❌ Error:', error.message);
  } finally {
    await client.end();
  }
}

queryDatabase();

