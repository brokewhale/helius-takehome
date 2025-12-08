/**
 * Migration script to add data_source column to existing databases
 * Run with: ts-node migrate-add-data-source.ts
 */

import 'dotenv/config';
import { Client } from 'pg';

async function migrate() {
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

    // Check if column already exists
    const columnCheck = await client.query(`
      SELECT column_name 
      FROM information_schema.columns 
      WHERE table_name = 'token_transfers' AND column_name = 'data_source'
    `);

    if (columnCheck.rows.length > 0) {
      console.log('✅ data_source column already exists\n');
    } else {
      console.log('🔄 Adding data_source column...');
      
      // Add column with default value
      await client.query(`
        ALTER TABLE token_transfers 
        ADD COLUMN data_source VARCHAR(20) NOT NULL DEFAULT 'streamed'
      `);
      
      console.log('✅ Column added\n');
    }

    // Create index if it doesn't exist
    console.log('🔄 Creating index on data_source...');
    await client.query(`
      CREATE INDEX IF NOT EXISTS idx_transfers_data_source 
      ON token_transfers(data_source, timestamp DESC)
    `);
    
    console.log('✅ Index created\n');

    // Update existing records: if they were inserted before this migration,
    // they're likely streamed data (since backfilling would have set the source)
    // But we'll mark them as 'streamed' by default
    const updateResult = await client.query(`
      UPDATE token_transfers 
      SET data_source = 'streamed' 
      WHERE data_source IS NULL OR data_source = ''
    `);
    
    if (updateResult.rowCount && updateResult.rowCount > 0) {
      console.log(`✅ Updated ${updateResult.rowCount} existing records to 'streamed'\n`);
    }

    // Show summary
    const summary = await client.query(`
      SELECT 
        data_source,
        COUNT(*) as count
      FROM token_transfers
      GROUP BY data_source
      ORDER BY count DESC
    `);
    
    console.log('📊 Current data source breakdown:');
    summary.rows.forEach(row => {
      console.log(`   ${row.data_source}: ${row.count} transfers`);
    });

    console.log('\n✅ Migration completed successfully!');

  } catch (error: any) {
    console.error('❌ Migration error:', error.message);
    process.exit(1);
  } finally {
    await client.end();
  }
}

migrate();

