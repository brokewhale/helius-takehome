/**
 * Test script to verify database and API connections
 * Run with: ts-node test-connection.ts
 */

import 'dotenv/config';
import { Client } from 'pg';
import axios from 'axios';
import { config } from '../../src/config';

async function testDatabase() {
  const dbUrl = process.env.DATABASE_URL;
  if (!dbUrl) {
    console.error('❌ DATABASE_URL not set');
    return false;
  }

  try {
    const client = new Client({ connectionString: dbUrl });
    await client.connect();
    console.log('✅ Database connection successful');
    
    // Test query
    const result = await client.query('SELECT NOW()');
    console.log('✅ Database query successful:', result.rows[0]);
    
    await client.end();
    return true;
  } catch (error: any) {
    console.error('❌ Database connection failed:', error.message);
    return false;
  }
}

async function testHeliusAPI() {
  const apiKey = process.env.HELIUS_API_KEY;
  if (!apiKey) {
    console.error('❌ HELIUS_API_KEY not set');
    return false;
  }

  try {
    // Test Helius RPC endpoint
    const response = await axios.post(
      `${config.rpcUrl}/?api-key=${apiKey}`,
      {
        jsonrpc: '2.0',
        id: 1,
        method: 'getSlot',
      },
      { timeout: 10000 }
    );

    if (response.data.error) {
      console.error('❌ Helius API error:', response.data.error);
      return false;
    }

    console.log('✅ Helius API connection successful');
    console.log('   Current slot:', response.data.result);
    return true;
  } catch (error: any) {
    console.error('❌ Helius API connection failed:', error.message);
    return false;
  }
}

async function testSchema() {
  const dbUrl = process.env.DATABASE_URL;
  if (!dbUrl) {
    return false;
  }

  try {
    const client = new Client({ connectionString: dbUrl });
    await client.connect();

    // Check if tables exist
    const tables = ['tokens', 'token_transfers', 'checkpoints'];
    for (const table of tables) {
      const result = await client.query(
        `SELECT EXISTS (
          SELECT FROM information_schema.tables 
          WHERE table_name = $1
        )`,
        [table]
      );
      
      if (result.rows[0].exists) {
        console.log(`✅ Table '${table}' exists`);
      } else {
        console.log(`❌ Table '${table}' does not exist`);
        console.log(`   Run: psql $DATABASE_URL -f schema.sql`);
        await client.end();
        return false;
      }
    }

    await client.end();
    return true;
  } catch (error: any) {
    console.error('❌ Schema check failed:', error.message);
    return false;
  }
}

async function main() {
  console.log('🔍 Testing connections...\n');

  const dbOk = await testDatabase();
  console.log('');
  
  const apiOk = await testHeliusAPI();
  console.log('');
  
  const schemaOk = await testSchema();
  console.log('');

  if (dbOk && apiOk && schemaOk) {
    console.log('✅ All checks passed! Ready to run the indexer.');
    console.log('\nNext steps:');
    console.log('  1. Backfill: npm run backfill');
    console.log('  2. Start indexing: npm start');
  } else {
    console.log('❌ Some checks failed. Please fix the issues above.');
    process.exit(1);
  }
}

main().catch(console.error);

