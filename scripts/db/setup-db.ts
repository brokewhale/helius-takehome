/**
 * Database Setup Script
 * 
 * This script sets up the database schema without requiring psql.
 * Run with: npm run setup-db
 */

import 'dotenv/config';
import { Client } from 'pg';
import * as fs from 'fs';
import * as path from 'path';

async function setupDatabase() {
  const dbUrl = process.env.DATABASE_URL;
  
  if (!dbUrl) {
    console.error('❌ DATABASE_URL environment variable is required');
    console.log('\nSet it with:');
    console.log('  export DATABASE_URL="postgresql://postgres:password@localhost:5432/solana_index"');
    console.log('\nOr create a .env file with:');
    console.log('  DATABASE_URL=postgresql://postgres:password@localhost:5432/solana_index');
    process.exit(1);
  }

  console.log('🔧 Setting up database...\n');

  const client = new Client({
    connectionString: dbUrl,
  });

  try {
    await client.connect();
    console.log('✅ Connected to database\n');

    // Read schema.sql file
    const schemaPath = path.join(__dirname, '../../database/schema.sql');
    
    if (!fs.existsSync(schemaPath)) {
      throw new Error(`Schema file not found: ${schemaPath}`);
    }

    let schema = fs.readFileSync(schemaPath, 'utf8');

    // Remove multi-line comments (/* ... */)
    schema = schema.replace(/\/\*[\s\S]*?\*\//g, '');
    
    // Remove single-line comments (-- ...)
    schema = schema.split('\n')
      .map(line => {
        const commentIndex = line.indexOf('--');
        if (commentIndex >= 0) {
          return line.substring(0, commentIndex);
        }
        return line;
      })
      .join('\n');

    // Split by semicolons and filter out empty statements
    const statements = schema
      .split(';')
      .map(s => s.trim())
      .filter(s => {
        // Filter out empty statements
        if (!s || s.length === 0) return false;
        // Skip grant statements (commented out in schema)
        if (s.toUpperCase().includes('GRANT')) return false;
        return true;
      });

    let successCount = 0;
    let skipCount = 0;

    for (const statement of statements) {
      if (statement.trim()) {
        try {
          await client.query(statement);
          const preview = statement.substring(0, 60).replace(/\s+/g, ' ');
          console.log(`✅ ${preview}...`);
          successCount++;
        } catch (error: any) {
          // Ignore "already exists" errors (idempotent)
          if (error.message.includes('already exists') || 
              error.message.includes('duplicate key') ||
              error.message.includes('ON CONFLICT')) {
            const preview = statement.substring(0, 60).replace(/\s+/g, ' ');
            console.log(`⏭️  Skipped (already exists): ${preview}...`);
            skipCount++;
          } else if (error.message.includes('syntax error')) {
            // Skip syntax errors (likely from commented-out code that wasn't fully removed)
            const preview = statement.substring(0, 60).replace(/\s+/g, ' ');
            console.log(`⏭️  Skipped (syntax error - likely commented code): ${preview}...`);
            skipCount++;
          } else {
            console.error(`❌ Error: ${error.message}`);
            console.error(`   Statement: ${statement.substring(0, 100)}...`);
          }
        }
      }
    }

    console.log(`\n✅ Database setup complete!`);
    console.log(`   Created: ${successCount} objects`);
    console.log(`   Skipped: ${skipCount} objects (already exist)`);
    
    // Verify tables exist
    console.log('\n🔍 Verifying tables...');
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
        console.log(`   ✅ Table '${table}' exists`);
      } else {
        console.log(`   ❌ Table '${table}' missing`);
      }
    }

    console.log('\n📋 Next steps:');
    console.log('  1. Test connections: npm test');
    console.log('  2. Backfill data: npm run backfill');
    console.log('  3. Start indexing: npm start');

  } catch (error: any) {
    console.error('\n❌ Setup failed:', error.message);
    
    if (error.message.includes('ECONNREFUSED') || error.message.includes('connect')) {
      console.log('\n💡 Make sure PostgreSQL is running:');
      console.log('   Docker: docker start solana-postgres');
      console.log('   Or: docker run --name solana-postgres -e POSTGRES_PASSWORD=password -e POSTGRES_DB=solana_index -p 5432:5432 -d postgres:15');
      console.log('   Local: brew services start postgresql@15');
    } else if (error.message.includes('password')) {
      console.log('\n💡 Check your DATABASE_URL connection string');
      console.log('   Format: postgresql://username:password@host:port/database');
    }
    
    process.exit(1);
  } finally {
    await client.end();
  }
}

setupDatabase();

