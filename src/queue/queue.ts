/**
 * Message Queue Service using Redis (functional)
 *
 * Implements peek & lock pattern to prevent data loss during DB outages.
 * When DB is down, transactions are queued and can be recovered later.
 */

import { getRedis } from '../redis';
import { TokenTransfer } from '../types';
import logger from '../logger';

const QUEUE_KEY = 'token_transfers:queue';
const PROCESSING_KEY = 'token_transfers:processing';
const LOCK_TIMEOUT = 30; // 30 seconds visibility timeout

/**
 * Push a transfer to the queue (non-blocking)
 */
export async function enqueue(transfer: TokenTransfer): Promise<void> {
  try {
    const redis = getRedis();
    const message = JSON.stringify(transfer);
    await redis.lpush(QUEUE_KEY, message);
  } catch (error) {
    logger.error({ err: error }, 'Failed to enqueue transfer');
    throw error;
  }
}

/**
 * Peek & Lock: Get next message and make it invisible to other workers
 * Returns null if queue is empty
 */
export async function peekAndLock(): Promise<{
  transfer: TokenTransfer;
  lockId: string;
} | null> {
  try {
    const redis = getRedis();
    // Move message from queue to processing set with lock
    const message = await redis.brpop(QUEUE_KEY, 1); // Block for 1 second

    if (!message || !message[1]) {
      return null; // Queue is empty
    }

    const transfer: TokenTransfer = JSON.parse(message[1]);
    const lockId = `${transfer.signature}:${Date.now()}`;

    // Add to processing set with expiration (lock timeout)
    await redis.setex(`${PROCESSING_KEY}:${lockId}`, LOCK_TIMEOUT, message[1]);

    return { transfer, lockId };
  } catch (error) {
    logger.error({ err: error }, 'Failed to peek and lock');
    return null;
  }
}

/**
 * Acknowledge successful processing - removes message from processing
 */
export async function acknowledge(lockId: string): Promise<void> {
  try {
    const redis = getRedis();
    await redis.del(`${PROCESSING_KEY}:${lockId}`);
  } catch (error) {
    logger.error({ err: error }, 'Failed to acknowledge');
  }
}

/**
 * Release lock - puts message back in queue (for retry)
 */
export async function release(
  lockId: string,
  transfer: TokenTransfer
): Promise<void> {
  try {
    const redis = getRedis();
    // Remove from processing
    await redis.del(`${PROCESSING_KEY}:${lockId}`);
    // Put back in queue
    const message = JSON.stringify(transfer);
    await redis.lpush(QUEUE_KEY, message);
  } catch (error) {
    logger.error({ err: error }, 'Failed to release lock');
  }
}

/**
 * Get queue size
 */
export async function getQueueSize(): Promise<number> {
  try {
    const redis = getRedis();
    return await redis.llen(QUEUE_KEY);
  } catch (error) {
    logger.error({ err: error }, 'Failed to get queue size');
    return 0;
  }
}

/**
 * Get processing count
 */
export async function getProcessingCount(): Promise<number> {
  try {
    const redis = getRedis();
    const keys = await redis.keys(`${PROCESSING_KEY}:*`);
    return keys.length;
  } catch (error) {
    logger.error({ err: error }, 'Failed to get processing count');
    return 0;
  }
}

/**
 * Recover expired locks (messages that were locked but never acknowledged)
 * This handles cases where a worker crashed while processing
 */
export async function recoverExpiredLocks(): Promise<number> {
  try {
    const redis = getRedis();
    const keys = await redis.keys(`${PROCESSING_KEY}:*`);
    let recovered = 0;

    for (const key of keys) {
      const ttl = await redis.ttl(key);
      // If TTL is -1 (no expiration) or expired, recover it
      if (ttl <= 0) {
        const message = await redis.get(key);
        if (message) {
          const transfer: TokenTransfer = JSON.parse(message);
          await release(key.replace(`${PROCESSING_KEY}:`, ''), transfer);
          recovered++;
        }
      }
    }

    return recovered;
  } catch (error) {
    logger.error({ err: error }, 'Failed to recover expired locks');
    return 0;
  }
}
