/**
 * Live Monitoring Script
 * 
 * Displays real-time statistics about the token transfer indexer
 * Run with: npm run monitor
 */

import 'dotenv/config';
import { Client } from 'pg';

async function monitor() {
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
    console.log('📊 Token Transfer Indexer - Live Monitor\n');
    console.log('Press Ctrl+C to exit\n');

    // Initial display
    await displayStats(client);

    // Update every 5 seconds
    const interval = setInterval(async () => {
      await displayStats(client);
    }, 5000);

    // Handle graceful shutdown
    process.on('SIGINT', async () => {
      clearInterval(interval);
      console.log('\n\n🛑 Monitoring stopped');
      await client.end();
      process.exit(0);
    });

  } catch (error: any) {
    console.error('❌ Failed to start monitor:', error.message);
    process.exit(1);
  }
}

async function displayStats(client: Client) {
  try {
    // Total transfers
    const total = await client.query('SELECT COUNT(*) as count FROM token_transfers');
    
    // Transfers in last minute
    const lastMinute = await client.query(
      `SELECT COUNT(*) as count FROM token_transfers 
       WHERE timestamp > NOW() - INTERVAL '1 minute'`
    );

    // Transfers in last hour
    const lastHour = await client.query(
      `SELECT COUNT(*) as count FROM token_transfers 
       WHERE timestamp > NOW() - INTERVAL '1 hour'`
    );

    // By token
    const byToken = await client.query(
      `SELECT 
         t.symbol,
         COUNT(*) as count,
         MAX(tt.timestamp) as last_transfer,
         SUM(tt.amount) as total_volume
       FROM token_transfers tt
       JOIN tokens t ON tt.token_mint = t.mint_address
       GROUP BY t.symbol
       ORDER BY count DESC`
    );

    // Latest checkpoint
    const checkpoint = await client.query(
      `SELECT slot, timestamp FROM checkpoints 
       WHERE service = 'transfer_indexer'
       ORDER BY timestamp DESC
       LIMIT 1`
    );

    // Latest transfers
    const latestTransfers = await client.query(
      `SELECT 
         tt.timestamp,
         t.symbol,
         tt.amount,
         LEFT(tt.from_account, 8) || '...' as from_account,
         LEFT(tt.to_account, 8) || '...' as to_account
       FROM token_transfers tt
       JOIN tokens t ON tt.token_mint = t.mint_address
       ORDER BY tt.timestamp DESC
       LIMIT 5`
    );

    // Clear screen (works on most terminals)
    process.stdout.write('\x1B[2J\x1B[0f');

    // Display stats
    console.log('📊 Token Transfer Indexer - Live Monitor');
    console.log('═'.repeat(60));
    console.log(`Total Transfers:     ${parseInt(total.rows[0].count).toLocaleString()}`);
    console.log(`Last Minute:        ${parseInt(lastMinute.rows[0].count).toLocaleString()} transfers`);
    console.log(`Last Hour:          ${parseInt(lastHour.rows[0].count).toLocaleString()} transfers`);
    
    if (checkpoint.rows.length > 0) {
      const checkpointTime = new Date(checkpoint.rows[0].timestamp);
      const timeAgo = Math.floor((Date.now() - checkpointTime.getTime()) / 1000);
      console.log(`Last Checkpoint:    Slot ${checkpoint.rows[0].slot} (${timeAgo}s ago)`);
    } else {
      console.log(`Last Checkpoint:    None`);
    }

    console.log('\n📈 Transfers by Token:');
    console.log('-'.repeat(60));
    if (byToken.rows.length > 0) {
      byToken.rows.forEach(row => {
        const lastTransfer = row.last_transfer ? new Date(row.last_transfer).toLocaleTimeString() : 'Never';
        console.log(`  ${row.symbol.padEnd(8)} ${parseInt(row.count).toLocaleString().padStart(10)} transfers | Volume: ${parseFloat(row.total_volume || 0).toFixed(2)} | Last: ${lastTransfer}`);
      });
    } else {
      console.log('  No transfers yet');
    }

    console.log('\n🕐 Latest Transfers:');
    console.log('-'.repeat(60));
    if (latestTransfers.rows.length > 0) {
      latestTransfers.rows.forEach(row => {
        const time = new Date(row.timestamp).toLocaleTimeString();
        console.log(`  ${time} | ${row.symbol.padEnd(6)} | ${parseFloat(row.amount).toFixed(4).padStart(12)} | ${row.from_account} → ${row.to_account}`);
      });
    } else {
      console.log('  No transfers yet');
    }

    console.log('\n' + '═'.repeat(60));
    console.log(`Updated: ${new Date().toLocaleTimeString()} | Press Ctrl+C to exit`);
    
  } catch (error: any) {
    console.error('❌ Error fetching stats:', error.message);
  }
}

monitor().catch(console.error);

