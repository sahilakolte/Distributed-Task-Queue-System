/**
 * Centralized configuration management for the distributed task queue system.
 */
import dotenv from 'dotenv';

dotenv.config();

const settings = {
  // API Gateway Settings
  gateway: {
    host: process.env.GATEWAY_HOST || '0.0.0.0',
    port: parseInt(process.env.GATEWAY_PORT || '8000', 10),
  },

  // RabbitMQ Settings
  rabbitmq: {
    host: process.env.RABBITMQ_HOST || 'localhost',
    port: parseInt(process.env.RABBITMQ_PORT || '5672', 10),
    user: process.env.RABBITMQ_USER || 'admin',
    password: process.env.RABBITMQ_PASSWORD || 'admin123',
    queueName: process.env.RABBITMQ_QUEUE_NAME || 'stock_price_requests',
    resultsQueueName: process.env.RABBITMQ_RESULTS_QUEUE_NAME || 'stock_price_results',

    // Connection URL
    get url() {
      return `amqp://${this.user}:${this.password}@${this.host}:${this.port}`;
    }
  },

  // Worker Settings
  worker: {
    // Number of worker instances to spawn (read from .env)
    numWorkers: parseInt(process.env.NUM_WORKERS || '3', 10),
  },

  // Client Simulator Settings
  client: {
    numClients: parseInt(process.env.NUM_CLIENTS || '5', 10),
    requestInterval: parseInt(process.env.REQUEST_INTERVAL || '2000', 10), // milliseconds
    simulationDuration: parseInt(process.env.SIMULATION_DURATION || '60000', 10), // milliseconds
    resultsLogFile: process.env.RESULTS_LOG_FILE || 'logs/stock_prices.log',
  },

  // Available Stock Tickers
  stockTickers: [
    'AAPL', 'GOOGL', 'MSFT', 'AMZN', 'TSLA',
    'META', 'NVDA', 'NFLX', 'BABA', 'V'
  ],

  // Logging
  logging: {
    level: process.env.LOG_LEVEL || 'info',
  },

  // Environment
  nodeEnv: process.env.NODE_ENV || 'development',
};

export default settings;