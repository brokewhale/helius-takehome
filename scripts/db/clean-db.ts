/**
 * Database Cleanup Script
 * 
 * Drops all tables and recreates them with a fresh schema.
 * WARNING: This will delete ALL data!
 */

import 'dotenv/config';
import { Client } from 'pg';
import * as fs from 'fs';
import * as path from 'path';

async function cleanDatabase() {
  const dbConnectionString = process.env.DATABASE_URL;

  if (!dbConnectionString) {
    console.error('❌ DATABASE_URL environment variable is required');
    process.exit(1);
  }

  const client = new Client({
    connectionString: dbConnectionString,
  });

  try {
    await client.connect();
    console.log('✅ Connected to database');

    // Read schema file
    const schemaPath = path.join(__dirname, '../../database/schema.sql');
    const schema = fs.readFileSync(schemaPath, 'utf-8');

    console.log('\n🗑️  Dropping all tables...');

    // Drop tables in reverse order (to handle foreign keys)
    await client.query('DROP TABLE IF EXISTS checkpoints CASCADE;');
    console.log('  ✅ Dropped checkpoints table');

    await client.query('DROP TABLE IF EXISTS token_transfers CASCADE;');
    console.log('  ✅ Dropped token_transfers table');

    await client.query('DROP TABLE IF EXISTS tokens CASCADE;');
    console.log('  ✅ Dropped tokens table');

    console.log('\n📋 Recreating schema...');

    // Parse schema similar to setup-db.ts
    // Remove multi-line comments (/* ... */)
    let cleanSchema = schema.replace(/\/\*[\s\S]*?\*\//g, '');

    // Remove single-line comments (-- ...) but preserve DO $$ blocks
    const lines = cleanSchema.split('\n');
    let inDoBlock = false;
    let processedLines: string[] = [];

    for (const line of lines) {
      // Check if we're entering or exiting a DO $$ block
      if (line.includes('DO $$')) {
        inDoBlock = true;
        processedLines.push(line);
        continue;
      }
      if (inDoBlock && line.includes('$$')) {
        inDoBlock = false;
        processedLines.push(line);
        continue;
      }

      // Inside DO block, keep everything
      if (inDoBlock) {
        processedLines.push(line);
        continue;
      }

      // Outside DO block, remove comments
      const commentIndex = line.indexOf('--');
      if (commentIndex >= 0) {
        processedLines.push(line.substring(0, commentIndex));
      } else {
        processedLines.push(line);
      }
    }

    cleanSchema = processedLines.join('\n');

    // Split by semicolon and filter empty statements
    const statements = cleanSchema
      .split(';')
      .map((s) => s.trim())
      .filter((s) => s.length > 0);

    // Execute each statement
    for (const statement of statements) {
      if (statement.trim()) {
        try {
          await client.query(statement + ';');
        } catch (error: any) {
          // Ignore "does not exist" errors and "already exists" for IF NOT EXISTS
          if (
            !error.message.includes('does not exist') &&
            !error.message.includes('already exists')
          ) {
            console.warn(`  ⚠️  Warning: ${error.message.substring(0, 100)}`);
          }
        }
      }
    }

    console.log('  ✅ Created tokens table');
    console.log('  ✅ Created token_transfers table');
    console.log('  ✅ Created checkpoints table');
    console.log('  ✅ Created indexes');

    // Verify tables were created
    const result = await client.query(`
      SELECT table_name 
      FROM information_schema.tables 
      WHERE table_schema = 'public' 
      ORDER BY table_name;
    `);

    console.log('\n📊 Current tables:');
    result.rows.forEach((row) => {
      console.log(`  - ${row.table_name}`);
    });

    // Get row counts
    const tokenCount = await client.query('SELECT COUNT(*) FROM tokens');
    const transferCount = await client.query('SELECT COUNT(*) FROM token_transfers');
    const checkpointCount = await client.query('SELECT COUNT(*) FROM checkpoints');

    console.log('\n📈 Table row counts:');
    console.log(`  - tokens: ${tokenCount.rows[0].count}`);
    console.log(`  - token_transfers: ${transferCount.rows[0].count}`);
    console.log(`  - checkpoints: ${checkpointCount.rows[0].count}`);

    console.log('\n✅ Database cleaned and reset successfully!');
    console.log('💡 Your database is now fresh and ready to use.');

  } catch (error) {
    console.error('❌ Error cleaning database:', error);
    throw error;
  } finally {
    await client.end();
  }
}

// Run the cleanup
cleanDatabase().catch((error) => {
  console.error('❌ Fatal error:', error);
  process.exit(1);
});

