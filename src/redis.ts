import Redis from 'ioredis';
import { config } from './config';
import logger from './logger';

let redisInstance: Redis | null = null;

export function getRedis(): Redis {
  if (!redisInstance) {
    redisInstance = new Redis(config.redisUrl, {
      maxRetriesPerRequest: 3,
      enableReadyCheck: true,
      connectTimeout: 2000,
      lazyConnect: false,
      retryStrategy: (times) => {
        if (times > 3) {
          return null;
        }
        return Math.min(times * 200, 1000);
      },
    });

    redisInstance.on('connect', () => logger.info('✅ Redis connected'));
    redisInstance.on('ready', () => logger.info('✅ Redis ready'));
    redisInstance.on('error', (err) =>
      logger.error({ err }, '❌ Redis error')
    );
    redisInstance.on('close', () =>
      logger.warn('⚠️  Redis connection closed')
    );
  }
  return redisInstance;
}

