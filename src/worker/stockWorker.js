/**
 * Stock Price Worker - Consumes messages from RabbitMQ and returns mock stock prices
 */
import amqp from 'amqplib';
import settings from '../config/settings.js';
import createLogger from '../utils/logger.js';

const logger = createLogger('worker');

class StockWorker {
  constructor(workerId) {
    this.workerId = workerId;
    this.connection = null;
    this.channel = null;
    this.queueName = settings.rabbitmq.queueName;
    this.resultsQueueName = settings.rabbitmq.resultsQueueName || 'stock_price_results';
    this.processedCount = 0;
    this.failedCount = 0;
    
    // Base prices for stock tickers (realistic values)
    this.basePrices = {
      'AAPL': 178.50,
      'GOOGL': 142.30,
      'MSFT': 378.90,
      'AMZN': 155.20,
      'TSLA': 248.50,
      'META': 355.80,
      'NVDA': 495.20,
      'NFLX': 485.30,
      'BABA': 78.90,
      'V': 258.70
    };
  }

  /**
   * Connect to RabbitMQ
   */
  async connect() {
    try {
      this.connection = await amqp.connect(settings.rabbitmq.url);
      this.channel = await this.connection.createChannel();

      // Assert both queues exist
      await this.channel.assertQueue(this.queueName, { durable: true });
      await this.channel.assertQueue(this.resultsQueueName, { durable: true });

      // Set prefetch to 1 - only process one message at a time
      await this.channel.prefetch(1);

      logger.info(`[${this.workerId}] Connected to RabbitMQ`);
      logger.info(`[${this.workerId}] Listening on queue: ${this.queueName}`);
      logger.info(`[${this.workerId}] Publishing results to: ${this.resultsQueueName}`);
      logger.info(`[${this.workerId}] Using MOCK PRICES for all stocks`);

      return true;
    } catch (error) {
      logger.error(`[${this.workerId}] Failed to connect to RabbitMQ: ${error.message}`);
      return false;
    }
  }

  /**
   * Generate mock stock price with realistic variance
   */
  getMockPrice(ticker) {
    // Get base price for the ticker
    const basePrice = this.basePrices[ticker] || 100.00;
    
    // Add random variance (+/- 5%)
    const variance = (Math.random() - 0.5) * 2 * 0.05 * basePrice;
    const price = parseFloat((basePrice + variance).toFixed(2));

    // Simulate processing delay (100-500ms)
    const processingTime = 100 + Math.floor(Math.random() * 400);

    logger.info(`[${this.workerId}] Generated price for ${ticker}: $${price} USD (took ${processingTime}ms)`);

    return {
      success: true,
      ticker,
      price,
      currency: 'USD',
      timestamp: new Date().toISOString(),
      source: 'Mock Data',
      processing_time_ms: processingTime
    };
  }

  /**
   * Simulate processing delay
   */
  async simulateProcessing() {
    const delay = 100 + Math.floor(Math.random() * 400); // 100-500ms
    return new Promise(resolve => setTimeout(resolve, delay));
  }

  /**
   * Process a single message
   */
  async processMessage(message) {
    try {
      const request = JSON.parse(message.content.toString());
      const { request_id, ticker, client_id, timestamp } = request;

      logger.info(`[${this.workerId}] 📨 Processing request ${request_id} for ${ticker} (client: ${client_id})`);

      // Simulate processing time
      await this.simulateProcessing();

      // Generate mock price
      const priceData = this.getMockPrice(ticker);

      // Prepare result message
      const result = {
        request_id,
        ticker,
        client_id,
        worker_id: this.workerId,
        request_timestamp: timestamp,
        processed_at: new Date().toISOString(),
        ...priceData
      };

      // Publish result to results queue
      await this.publishResult(result);

      // Acknowledge message
      this.channel.ack(message);
      this.processedCount++;

      logger.info(
        `[${this.workerId}] ✅ Completed ${request_id} | ${ticker}: $${priceData.price} | ` +
        `Total: ${this.processedCount} processed, ${this.failedCount} failed`
      );

    } catch (error) {
      logger.error(`[${this.workerId}] ❌ Error processing message: ${error.message}`);
      
      // Reject and requeue the message
      this.channel.nack(message, false, true);
      this.failedCount++;
    }
  }

  /**
   * Publish result to results queue
   */
  async publishResult(result) {
    try {
      const messageBody = JSON.stringify(result);
      
      this.channel.sendToQueue(
        this.resultsQueueName,
        Buffer.from(messageBody),
        {
          persistent: true,
          contentType: 'application/json',
          timestamp: Date.now()
        }
      );

      logger.info(`[${this.workerId}] 📤 Published result for ${result.ticker} to results queue`);
    } catch (error) {
      logger.error(`[${this.workerId}] Failed to publish result: ${error.message}`);
    }
  }

  /**
   * Start consuming messages
   */
  async start() {
    try {
      logger.info(`[${this.workerId}] 🚀 Starting to consume messages...`);

      await this.channel.consume(this.queueName, async (message) => {
        if (message) {
          await this.processMessage(message);
        }
      });

      logger.info(`[${this.workerId}] ✓ Worker is running and waiting for messages`);
      logger.info(`[${this.workerId}] 📊 Press Ctrl+C to stop`);
    } catch (error) {
      logger.error(`[${this.workerId}] Error starting consumer: ${error.message}`);
      throw error;
    }
  }

  /**
   * Print statistics
   */
  printStats() {
    logger.info('='.repeat(60));
    logger.info(`[${this.workerId}] Worker Statistics`);
    logger.info('='.repeat(60));
    logger.info(`Total Processed: ${this.processedCount}`);
    logger.info(`Total Failed: ${this.failedCount}`);
    logger.info(`Success Rate: ${this.processedCount > 0 ? ((this.processedCount / (this.processedCount + this.failedCount)) * 100).toFixed(2) : 0}%`);
    logger.info('='.repeat(60));
  }

  /**
   * Graceful shutdown
   */
  async shutdown() {
    try {
      logger.info(`[${this.workerId}] 🛑 Shutting down...`);
      
      this.printStats();

      if (this.channel) {
        await this.channel.close();
      }
      if (this.connection) {
        await this.connection.close();
      }

      logger.info(`[${this.workerId}] Shutdown complete`);
    } catch (error) {
      logger.error(`[${this.workerId}] Error during shutdown: ${error.message}`);
    }
  }
}

/**
 * Main entry point
 */
const main = async () => {
  const workerId = process.env.WORKER_ID || `worker_${Math.random().toString(36).substr(2, 9)}`;
  const worker = new StockWorker(workerId);

  try {
    const connected = await worker.connect();
    if (!connected) {
      logger.error('Failed to connect to RabbitMQ. Exiting...');
      process.exit(1);
    }

    await worker.start();

    // Handle graceful shutdown
    process.on('SIGINT', async () => {
      logger.info('Received SIGINT signal');
      await worker.shutdown();
      process.exit(0);
    });

    process.on('SIGTERM', async () => {
      logger.info('Received SIGTERM signal');
      await worker.shutdown();
      process.exit(0);
    });

  } catch (error) {
    logger.error(`Fatal error: ${error.message}`);
    process.exit(1);
  }
};

// Run if this is the main module
if (import.meta.url === `file://${process.argv[1]}`) {
  main();
}

export default StockWorker;