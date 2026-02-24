const mongoose = require('mongoose');
const dotenv = require('dotenv');

dotenv.config();

const log = {
  info: (...args) => console.log('[db]', ...args),
  warn: (...args) => console.warn('[db]', ...args),
  error: (...args) => console.error('[db]', ...args),
};

const MONGO_URI = process.env.MONGO_URI;
const MAX_RETRIES = Number(process.env.DB_CONNECT_RETRIES || 5);
const INITIAL_RETRY_DELAY_MS = Number(process.env.DB_RETRY_DELAY_MS || 2000);
const SERVER_SELECTION_TIMEOUT_MS = Number(process.env.DB_SERVER_SELECTION_TIMEOUT_MS || 8000);
const SOCKET_TIMEOUT_MS = Number(process.env.DB_SOCKET_TIMEOUT_MS || 45000);
const MAX_POOL_SIZE = Number(process.env.DB_MAX_POOL_SIZE || 10);

if (!MONGO_URI) {
  throw new Error('Missing required environment variable: MONGO_URI');
}

let connectionPromise = null;
let signalHandlersRegistered = false;

function registerConnectionEvents() {
  mongoose.connection.on('connected', () => {
    log.info('MongoDB connection established');
  });

  mongoose.connection.on('error', (error) => {
    log.error('MongoDB connection error', {
      message: error.message,
      code: error.code,
    });
  });

  mongoose.connection.on('disconnected', () => {
    log.warn('MongoDB disconnected');
  });
}

function registerSignalHandlers() {
  if (signalHandlersRegistered) {
    return;
  }

  const shutdown = async (signal) => {
    try {
      log.info(`Received ${signal}. Closing MongoDB connection...`);
      await mongoose.connection.close();
      log.info('MongoDB connection closed');
      process.exit(0);
    } catch (error) {
      log.error('Error while closing MongoDB connection', {
        message: error.message,
      });
      process.exit(1);
    }
  };

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  signalHandlersRegistered = true;
}

async function connectWithRetry(attempt = 1) {
  try {
    await mongoose.connect(MONGO_URI, {
      serverSelectionTimeoutMS: SERVER_SELECTION_TIMEOUT_MS,
      socketTimeoutMS: SOCKET_TIMEOUT_MS,
      maxPoolSize: MAX_POOL_SIZE,
    });

    return mongoose.connection;
  } catch (error) {
    const willRetry = attempt < MAX_RETRIES;
    log.error('MongoDB connection attempt failed', {
      attempt,
      maxRetries: MAX_RETRIES,
      willRetry,
      message: error.message,
      code: error.code,
    });

    if (!willRetry) {
      throw new Error(`Unable to connect to MongoDB after ${MAX_RETRIES} attempts`);
    }

    const delayMs = INITIAL_RETRY_DELAY_MS * Math.pow(2, attempt - 1);
    await new Promise((resolve) => setTimeout(resolve, delayMs));
    return connectWithRetry(attempt + 1);
  }
}

async function connectDB() {
  if (mongoose.connection.readyState === 1) {
    return mongoose.connection;
  }

  if (connectionPromise) {
    return connectionPromise;
  }

  registerConnectionEvents();
  registerSignalHandlers();

  connectionPromise = connectWithRetry();

  try {
    return await connectionPromise;
  } finally {
    connectionPromise = null;
  }
}

module.exports = connectDB;
