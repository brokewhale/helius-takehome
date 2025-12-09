/**
 * Script to add devnet tokens to the database
 * Run with: ts-node scripts/db/add-devnet-tokens.ts
 */

import 'dotenv/config';
import { Client } from 'pg';

async function addDevnetTokens() {
  const dbUrl = process.env.DATABASE_URL || 'postgresql://postgres:password@localhost:5432/solana_index';
  
  const client = new Client({ connectionString: dbUrl });
  
  try {
    await client.connect();
    console.log('✅ Connected to database');
    
    // Insert devnet tokens
    const tokens = [
      { mint: 'Gh9ZwEmdLJ8DscKNTkTqPbNwLNNBjuSzaG9Vp2KGtKJr', symbol: 'USDC', name: 'USD Coin (Devnet)', decimals: 6 },
      { mint: '4zMMC9srt5Ri5X14GAgXhaHii3GnPAEERYPJgZJDncDU', symbol: 'USDT', name: 'Tether USD (Devnet)', decimals: 6 },
    ];
    
    for (const token of tokens) {
      const result = await client.query(
        `INSERT INTO tokens (mint_address, symbol, name, decimals)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (mint_address) DO NOTHING`,
        [token.mint, token.symbol, token.name, token.decimals]
      );
      
      if (result.rowCount && result.rowCount > 0) {
        console.log(`✅ Added token: ${token.symbol} (${token.mint.substring(0, 8)}...)`);
      } else {
        console.log(`ℹ️  Token already exists: ${token.symbol} (${token.mint.substring(0, 8)}...)`);
      }
    }
    
    console.log('\n✅ Devnet tokens added successfully!');
  } catch (error: any) {
    console.error('❌ Error:', error.message);
    process.exit(1);
  } finally {
    await client.end();
  }
}

addDevnetTokens();
