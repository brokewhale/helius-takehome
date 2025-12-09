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

    // Extract DO $$ blocks first (they need to stay intact)
    const doBlockRegex = /DO\s+\$\$[\s\S]*?\$\$;/g;
    const doBlocks: string[] = [];
    let doBlockIndex = 0;
    cleanSchema = cleanSchema.replace(doBlockRegex, (match) => {
      const placeholder = `__DO_BLOCK_${doBlockIndex}__`;
      doBlocks.push(match.trim());
      doBlockIndex++;
      return placeholder;
    });

    // Remove single-line comments (-- ...) but preserve placeholders
    const lines = cleanSchema.split('\n');
    let processedLines: string[] = [];

    for (const line of lines) {
      // Skip lines that are DO block placeholders
      if (line.includes('__DO_BLOCK_')) {
        processedLines.push(line);
        continue;
      }

      // Remove comments
      const commentIndex = line.indexOf('--');
      if (commentIndex >= 0) {
        processedLines.push(line.substring(0, commentIndex));
      } else {
        processedLines.push(line);
      }
    }

    cleanSchema = processedLines.join('\n');

    // Split by semicolon and filter empty statements
    let statements = cleanSchema
      .split(';')
      .map((s) => s.trim())
      .filter((s) => s.length > 0);

    // Replace DO block placeholders with actual blocks
    for (let i = 0; i < statements.length; i++) {
      for (let j = 0; j < doBlocks.length; j++) {
        if (statements[i].includes(`__DO_BLOCK_${j}__`)) {
          statements[i] = statements[i].replace(`__DO_BLOCK_${j}__`, doBlocks[j]);
        }
      }
    }

    // Add DO blocks as separate statements if they weren't already included
    for (const doBlock of doBlocks) {
      if (!statements.some(s => s.includes(doBlock))) {
        statements.push(doBlock);
      }
    }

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

    // Update token created_at timestamps to current time
    console.log('\n🕐 Updating token created_at timestamps...');
    
    // Check the database timezone
    let dbTimezone: string;
    try {
      const timezoneResult = await client.query('SHOW timezone');
      dbTimezone = timezoneResult.rows[0]?.timezone || 'UTC';
      console.log(`  📍 Database timezone: ${dbTimezone}`);
    } catch (error) {
      dbTimezone = 'UTC';
      console.log(`  📍 Database timezone: ${dbTimezone} (default, query failed)`);
    }
    
    // Get the local timezone from the system
    const localTimezone = Intl.DateTimeFormat().resolvedOptions().timeZone;
    console.log(`  📍 Local timezone: ${localTimezone}`);
    
    // Set session timezone to local timezone for this update
    // This ensures NOW() returns the current time in the local timezone
    await client.query(`SET timezone = '${localTimezone}'`);
    
    // Update timestamps using NOW() which will now use the local timezone
    const updateResult = await client.query(`
      UPDATE tokens 
      SET created_at = NOW()
      WHERE created_at IS NOT NULL;
    `);
    
    // Verify the update (still using local timezone)
    const verifyResult = await client.query(`
      SELECT mint_address, created_at, NOW() as current_db_time
      FROM tokens
      LIMIT 1;
    `);
    
    // Reset timezone back to original (only if we have a valid timezone)
    if (dbTimezone && dbTimezone !== 'undefined') {
      try {
        await client.query(`SET timezone = '${dbTimezone}'`);
      } catch (error) {
        // If reset fails, try UTC as fallback
        await client.query(`SET timezone = 'UTC'`);
      }
    }
    
    if (verifyResult.rows.length > 0) {
      console.log(`  ✅ Updated ${updateResult.rowCount} token(s)`);
      console.log(`  📅 Sample: ${verifyResult.rows[0].mint_address.substring(0, 8)}... created_at = ${verifyResult.rows[0].created_at}`);
      console.log(`  📅 Database NOW() (in ${localTimezone}) = ${verifyResult.rows[0].current_db_time}`);
    }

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

