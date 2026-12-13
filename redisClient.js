const { createClient } = require('redis');

let redisClient = null;
let isReady = false;

async function initRedis() {
  const url = process.env.REDIS_URL;
  if (!url) {
    console.warn('REDIS_URL not set; skipping Redis cache.');
    return null;
  }

  redisClient = createClient({ url });

  redisClient.on('error', (err) => {
    isReady = false;
    console.error('Redis Client Error:', err.message);
  });

  redisClient.on('ready', () => {
    isReady = true;
    console.log('Redis connected and ready.');
  });

  redisClient.on('end', () => {
    isReady = false;
  });

  try {
    await redisClient.connect();
    isReady = true;
  } catch (err) {
    isReady = false;
    console.error('Initial Redis connection failed:', err.message);
  }

  return redisClient;
}

async function getCache(key) {
  if (!redisClient || !isReady) return null;
  try {
    const raw = await redisClient.get(key);
    return raw ? JSON.parse(raw) : null;
  } catch (err) {
    console.error(`Redis GET error for ${key}:`, err.message);
    return null;
  }
}

async function setCache(key, value, ttlSeconds = 120) {
  if (!redisClient || !isReady) return;
  try {
    await redisClient.set(key, JSON.stringify(value), { EX: ttlSeconds });
  } catch (err) {
    console.error(`Redis SET error for ${key}:`, err.message);
  }
}

async function invalidateCache(keys) {
  if (!redisClient || !isReady) return;
  try {
    const list = Array.isArray(keys) ? keys : [keys];
    if (list.length > 0) {
      await redisClient.del(list);
    }
  } catch (err) {
    console.error('Redis DEL error:', err.message);
  }
}

module.exports = {
  initRedis,
  getCache,
  setCache,
  invalidateCache,
};