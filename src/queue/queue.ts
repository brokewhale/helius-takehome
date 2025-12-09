/**
 * Message Queue Service using Redis
 * 
 * Implements peek & lock pattern to prevent data loss during DB outages.
 * When DB is down, transactions are queued and can be recovered later.
 */

import Redis from 'ioredis';
import { TokenTransfer } from '../types';

export class MessageQueue {
  private redis: Redis;
  private queueKey = 'token_transfers:queue';
  private processingKey = 'token_transfers:processing';
  private lockTimeout = 30; // 30 seconds visibility timeout

  constructor(redisUrl?: string) {
    const url = redisUrl || process.env.REDIS_URL || 'redis://localhost:6379';
    this.redis = new Redis(url, {
      maxRetriesPerRequest: 3, // Limit retries to prevent hanging
      enableReadyCheck: true,
      connectTimeout: 2000, // 2 second connection timeout
      lazyConnect: false,
      retryStrategy: (times) => {
        if (times > 3) {
          // Stop retrying after 3 attempts
          return null;
        }
        return Math.min(times * 200, 1000);
      },
    });

    // Handle connection events
    this.redis.on('connect', () => {
      console.log('✅ Redis connected');
    });

    this.redis.on('ready', () => {
      console.log('✅ Redis ready');
    });

    this.redis.on('error', (error) => {
      console.error('❌ Redis error:', error.message);
    });

    this.redis.on('close', () => {
      console.warn('⚠️  Redis connection closed');
    });
  }

  /**
   * Push a transfer to the queue (non-blocking)
   * This is called by the indexer when it receives data from Helius
   */
  async enqueue(transfer: TokenTransfer): Promise<void> {
    try {
      const message = JSON.stringify(transfer);
      await this.redis.lpush(this.queueKey, message);
    } catch (error) {
      console.error('❌ Failed to enqueue transfer:', error);
      throw error;
    }
  }

  /**
   * Peek & Lock: Get next message and make it invisible to other workers
   * Returns null if queue is empty
   */
  async peekAndLock(): Promise<{ transfer: TokenTransfer; lockId: string } | null> {
    try {
      // Move message from queue to processing set with lock
      const message = await this.redis.brpop(this.queueKey, 1); // Block for 1 second

      if (!message || !message[1]) {
        return null; // Queue is empty
      }

      const transfer: TokenTransfer = JSON.parse(message[1]);
      const lockId = `${transfer.signature}:${Date.now()}`;

      // Add to processing set with expiration (lock timeout)
      await this.redis.setex(
        `${this.processingKey}:${lockId}`,
        this.lockTimeout,
        message[1]
      );

      return { transfer, lockId };
    } catch (error) {
      console.error('❌ Failed to peek and lock:', error);
      return null;
    }
  }

  /**
   * Acknowledge successful processing - removes message from processing
   */
  async acknowledge(lockId: string): Promise<void> {
    try {
      await this.redis.del(`${this.processingKey}:${lockId}`);
    } catch (error) {
      console.error('❌ Failed to acknowledge:', error);
    }
  }

  /**
   * Release lock - puts message back in queue (for retry)
   */
  async release(lockId: string, transfer: TokenTransfer): Promise<void> {
    try {
      // Remove from processing
      await this.redis.del(`${this.processingKey}:${lockId}`);
      // Put back in queue
      const message = JSON.stringify(transfer);
      await this.redis.lpush(this.queueKey, message);
    } catch (error) {
      console.error('❌ Failed to release lock:', error);
    }
  }

  /**
   * Get queue size
   */
  async getQueueSize(): Promise<number> {
    try {
      return await this.redis.llen(this.queueKey);
    } catch (error) {
      console.error('❌ Failed to get queue size:', error);
      return 0;
    }
  }

  /**
   * Get processing count
   */
  async getProcessingCount(): Promise<number> {
    try {
      const keys = await this.redis.keys(`${this.processingKey}:*`);
      return keys.length;
    } catch (error) {
      console.error('❌ Failed to get processing count:', error);
      return 0;
    }
  }

  /**
   * Recover expired locks (messages that were locked but never acknowledged)
   * This handles cases where a worker crashed while processing
   */
  async recoverExpiredLocks(): Promise<number> {
    try {
      const keys = await this.redis.keys(`${this.processingKey}:*`);
      let recovered = 0;

      for (const key of keys) {
        const ttl = await this.redis.ttl(key);
        // If TTL is -1 (no expiration) or expired, recover it
        if (ttl <= 0) {
          const message = await this.redis.get(key);
          if (message) {
            const transfer: TokenTransfer = JSON.parse(message);
            await this.release(key.replace(`${this.processingKey}:`, ''), transfer);
            recovered++;
          }
        }
      }

      return recovered;
    } catch (error) {
      console.error('❌ Failed to recover expired locks:', error);
      return 0;
    }
  }

  /**
   * Close Redis connection
   */
  async close(): Promise<void> {
    await this.redis.quit();
  }
}

