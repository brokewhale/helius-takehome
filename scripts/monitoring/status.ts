/**
 * Status Check Script
 * 
 * Displays current status of the token transfer indexer
 * Run with: npm run status
 */

import 'dotenv/config';
import { Client } from 'pg';

async function status() {
  const dbUrl = process.env.DATABASE_URL;
  
  if (!dbUrl) {
    console.error('❌ DATABASE_URL environment variable is required');
    process.exit(1);
  }

  const client = new Client({
    connectionString: dbUrl,
  });

  try {
    await client.connect();

    // Overall stats
    const stats = await client.query(`
      SELECT 
        (SELECT COUNT(*) FROM token_transfers) as total_transfers,
        (SELECT COUNT(*) FROM token_transfers WHERE timestamp > NOW() - INTERVAL '1 hour') as last_hour,
        (SELECT COUNT(*) FROM token_transfers WHERE timestamp > NOW() - INTERVAL '24 hours') as last_24_hours,
        (SELECT MIN(timestamp) FROM token_transfers) as first_transfer,
        (SELECT MAX(timestamp) FROM token_transfers) as latest_transfer,
        (SELECT slot FROM checkpoints WHERE service = 'transfer_indexer' ORDER BY timestamp DESC LIMIT 1) as last_slot,
        (SELECT timestamp FROM checkpoints WHERE service = 'transfer_indexer' ORDER BY timestamp DESC LIMIT 1) as last_checkpoint_time
    `);

    // By token
    const byToken = await client.query(`
      SELECT 
        t.symbol,
        t.name,
        COUNT(*) as count,
        SUM(tt.amount) as total_volume,
        MIN(tt.timestamp) as first_transfer,
        MAX(tt.timestamp) as last_transfer
      FROM token_transfers tt
      JOIN tokens t ON tt.token_mint = t.mint_address
      GROUP BY t.symbol, t.name
      ORDER BY count DESC
    `);

    // Recent activity
    const recentActivity = await client.query(`
      SELECT 
        DATE_TRUNC('minute', timestamp) as minute,
        COUNT(*) as transfers
      FROM token_transfers
      WHERE timestamp > NOW() - INTERVAL '10 minutes'
      GROUP BY minute
      ORDER BY minute DESC
      LIMIT 10
    `);

    const stat = stats.rows[0];

    console.log('\n📊 Token Transfer Indexer - Status Report');
    console.log('═'.repeat(70));
    
    console.log('\n📈 Overall Statistics:');
    console.log(`  Total Transfers:      ${parseInt(stat.total_transfers || 0).toLocaleString()}`);
    console.log(`  Last Hour:            ${parseInt(stat.last_hour || 0).toLocaleString()} transfers`);
    console.log(`  Last 24 Hours:        ${parseInt(stat.last_24_hours || 0).toLocaleString()} transfers`);
    
    if (stat.first_transfer) {
      console.log(`  First Transfer:        ${new Date(stat.first_transfer).toLocaleString()}`);
    }
    if (stat.latest_transfer) {
      const latest = new Date(stat.latest_transfer);
      const timeAgo = Math.floor((Date.now() - latest.getTime()) / 1000);
      console.log(`  Latest Transfer:       ${latest.toLocaleString()} (${timeAgo}s ago)`);
    } else {
      console.log(`  Latest Transfer:       None`);
    }

    if (stat.last_slot) {
      const checkpointTime = stat.last_checkpoint_time ? new Date(stat.last_checkpoint_time) : null;
      const timeAgo = checkpointTime ? Math.floor((Date.now() - checkpointTime.getTime()) / 1000) : null;
      console.log(`  Last Checkpoint:       Slot ${stat.last_slot}${timeAgo ? ` (${timeAgo}s ago)` : ''}`);
    } else {
      console.log(`  Last Checkpoint:       None`);
    }

    console.log('\n🪙 Transfers by Token:');
    console.log('-'.repeat(70));
    if (byToken.rows.length > 0) {
      console.log('  Token'.padEnd(12) + 'Count'.padStart(12) + 'Volume'.padStart(20) + 'Last Transfer'.padStart(20));
      console.log('-'.repeat(70));
      byToken.rows.forEach(row => {
        const lastTransfer = row.last_transfer ? new Date(row.last_transfer).toLocaleString() : 'Never';
        const volume = parseFloat(row.total_volume || 0).toLocaleString(undefined, { maximumFractionDigits: 2 });
        console.log(`  ${row.symbol.padEnd(10)} ${parseInt(row.count).toLocaleString().padStart(10)} ${volume.padStart(18)} ${lastTransfer.padStart(18)}`);
      });
    } else {
      console.log('  No transfers recorded yet');
    }

    console.log('\n⏱️  Recent Activity (Last 10 Minutes):');
    console.log('-'.repeat(70));
    if (recentActivity.rows.length > 0) {
      recentActivity.rows.forEach(row => {
        const minute = new Date(row.minute).toLocaleTimeString();
        console.log(`  ${minute}: ${parseInt(row.transfers).toLocaleString()} transfers`);
      });
    } else {
      console.log('  No recent activity');
    }

    // Database health
    const dbHealth = await client.query(`
      SELECT 
        (SELECT COUNT(*) FROM tokens) as token_count,
        (SELECT COUNT(*) FROM checkpoints) as checkpoint_count
    `);

    console.log('\n💾 Database Health:');
    console.log(`  Tokens Tracked:       ${dbHealth.rows[0].token_count}`);
    console.log(`  Checkpoints:          ${dbHealth.rows[0].checkpoint_count}`);

    console.log('\n' + '═'.repeat(70));
    console.log(`Report Generated: ${new Date().toLocaleString()}\n`);

  } catch (error: any) {
    console.error('❌ Error fetching status:', error.message);
    process.exit(1);
  } finally {
    await client.end();
  }
}

status();

