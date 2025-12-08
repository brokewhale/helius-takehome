import { Client } from 'pg';
import axios from 'axios';

/**
 * Recovery Service
 * 
 * Handles recovery after failures by identifying missing data gaps
 * and fetching missing transactions from Helius.
 */
export class RecoveryService {
  private dbClient: Client;
  private heliusApiKey: string;
  private baseUrl = 'https://api-mainnet.helius-rpc.com/v0';

  constructor(dbConnectionString: string, heliusApiKey: string) {
    this.dbClient = new Client({
      connectionString: dbConnectionString,
    });
    this.heliusApiKey = heliusApiKey;
  }

  /**
   * Recover missing data between last checkpoint and current slot
   */
  async recoverFromFailure(): Promise<void> {
    await this.dbClient.connect();

    try {
      const checkpoint = await this.getLastCheckpoint();
      if (!checkpoint) {
        console.log('⚠️  No checkpoint found, cannot recover');
        return;
      }

      console.log(`🔄 Recovering from slot ${checkpoint.slot}`);

      const currentSlot = await this.getCurrentSlot();
      console.log(`📊 Current slot: ${currentSlot}`);

      if (checkpoint.slot >= currentSlot) {
        console.log('✅ No recovery needed, already up to date');
        return;
      }

      console.log(`📈 Gap detected: ${currentSlot - checkpoint.slot} slots`);
      console.log('⚠️  Note: Slot-based recovery requires fetching transactions by slot range.');
      console.log('⚠️  This is a simplified version. For production, implement slot-based fetching.');

    } catch (error) {
      console.error('❌ Recovery failed:', error);
      throw error;
    } finally {
      await this.dbClient.end();
    }
  }

  /**
   * Get last checkpoint from database
   */
  private async getLastCheckpoint(): Promise<{ slot: number; timestamp: Date } | null> {
    const result = await this.dbClient.query(
      `SELECT slot, timestamp FROM checkpoints 
       WHERE service = $1 
       ORDER BY timestamp DESC 
       LIMIT 1`,
      ['transfer_indexer']
    );

    if (result.rows.length === 0) {
      return null;
    }

    return {
      slot: result.rows[0].slot,
      timestamp: result.rows[0].timestamp,
    };
  }

  /**
   * Get current slot from Helius RPC
   */
  private async getCurrentSlot(): Promise<number> {
    try {
      const response = await axios.post(
        `https://mainnet.helius-rpc.com/?api-key=${this.heliusApiKey}`,
        {
          jsonrpc: '2.0',
          id: 1,
          method: 'getSlot',
        },
        {
          timeout: 10000,
        }
      );

      if (response.data.error) {
        throw new Error(`RPC error: ${response.data.error.message}`);
      }

      return response.data.result;
    } catch (error) {
      console.error('❌ Failed to get current slot:', error);
      throw error;
    }
  }
}

