/**
 * Stock Price Worker - Consumes messages from RabbitMQ and returns mock stock prices.
 *
 * Each worker instance identifies itself by WORKER_ID (injected by workerManager.js
 * or set manually).  Every log line and every result message carries this ID so you
 * can see exactly which worker handled each request.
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

  // ─── Connection ────────────────────────────────────────────────────────────

  async connect() {
    try {
      this.connection = await amqp.connect(settings.rabbitmq.url);
      this.channel = await this.connection.createChannel();

      await this.channel.assertQueue(this.queueName, { durable: true });
      await this.channel.assertQueue(this.resultsQueueName, { durable: true });

      // prefetch=1 ensures RabbitMQ sends the next message only after this
      // worker acks the previous one → true round-robin across workers.
      await this.channel.prefetch(1);

      logger.info(`[${this.workerId}] ✓ Connected to RabbitMQ`);
      logger.info(`[${this.workerId}] Listening on queue   : ${this.queueName}`);
      logger.info(`[${this.workerId}] Publishing results to: ${this.resultsQueueName}`);
      logger.info(`[${this.workerId}] Using MOCK PRICES for all stocks`);

      return true;
    } catch (error) {
      logger.error(`[${this.workerId}] Failed to connect to RabbitMQ: ${error.message}`);
      return false;
    }
  }

  // ─── Price generation ──────────────────────────────────────────────────────

  getMockPrice(ticker) {
    const basePrice = this.basePrices[ticker] || 100.00;
    const variance = (Math.random() - 0.5) * 2 * 0.05 * basePrice;
    const price = parseFloat((basePrice + variance).toFixed(2));
    const processingTime = 100 + Math.floor(Math.random() * 400);

    logger.info(
      `[${this.workerId}] Generated price for ${ticker}: $${price} USD ` +
      `(processing: ${processingTime}ms)`
    );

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

  async simulateProcessing() {
    const delay = 100 + Math.floor(Math.random() * 400);
    return new Promise(resolve => setTimeout(resolve, delay));
  }

  // ─── Message handling ──────────────────────────────────────────────────────

  async processMessage(message) {
    try {
      const request = JSON.parse(message.content.toString());
      const { request_id, ticker, client_id, timestamp } = request;

      logger.info(
        `[${this.workerId}] 📨 Received  request_id=${request_id} | ` +
        `ticker=${ticker} | client=${client_id}`
      );

      await this.simulateProcessing();

      const priceData = this.getMockPrice(ticker);

      const result = {
        request_id,
        ticker,
        client_id,
        worker_id: this.workerId,          // ← which worker handled this
        request_timestamp: timestamp,
        processed_at: new Date().toISOString(),
        ...priceData
      };

      await this.publishResult(result);
      this.channel.ack(message);
      this.processedCount++;

      logger.info(
        `[${this.workerId}] Completed request_id=${request_id} | ` +
        `ticker=${ticker} → $${priceData.price} | ` +
        `processed=${this.processedCount} failed=${this.failedCount} ` +
        `[responded by ${this.workerId}]`
      );

    } catch (error) {
      logger.error(`[${this.workerId}] Error processing message: ${error.message}`);
      this.channel.nack(message, false, true); // requeue
      this.failedCount++;
    }
  }

  async publishResult(result) {
    try {
      this.channel.sendToQueue(
        this.resultsQueueName,
        Buffer.from(JSON.stringify(result)),
        {
          persistent: true,
          contentType: 'application/json',
          timestamp: Date.now()
        }
      );
      logger.info(
        `[${this.workerId}] 📤 Published result for ${result.ticker} ` +
        `(worker_id=${result.worker_id})`
      );
    } catch (error) {
      logger.error(`[${this.workerId}] Failed to publish result: ${error.message}`);
    }
  }

  // ─── Lifecycle ─────────────────────────────────────────────────────────────

  async start() {
    try {
      logger.info(`[${this.workerId}] Starting consumer...`);

      await this.channel.consume(this.queueName, async (message) => {
        if (message) await this.processMessage(message);
      });

      logger.info(`[${this.workerId}] ✓ Ready – waiting for messages`);
    } catch (error) {
      logger.error(`[${this.workerId}] Error starting consumer: ${error.message}`);
      throw error;
    }
  }

  printStats() {
    const total = this.processedCount + this.failedCount;
    const rate = total > 0
      ? ((this.processedCount / total) * 100).toFixed(2)
      : '0.00';

    logger.info('='.repeat(60));
    logger.info(`[${this.workerId}] Statistics`);
    logger.info('='.repeat(60));
    logger.info(`Processed : ${this.processedCount}`);
    logger.info(`Failed    : ${this.failedCount}`);
    logger.info(`Success % : ${rate}%`);
    logger.info('='.repeat(60));
  }

  async shutdown() {
    try {
      logger.info(`[${this.workerId}] Shutting down...`);
      this.printStats();
      if (this.channel) await this.channel.close();
      if (this.connection) await this.connection.close();
      logger.info(`[${this.workerId}] Shutdown complete`);
    } catch (error) {
      logger.error(`[${this.workerId}] Error during shutdown: ${error.message}`);
    }
  }
}

// ─── Entry point ─────────────────────────────────────────────────────────────

const main = async () => {
  // WORKER_ID is injected by workerManager.js; falls back to a random id for
  // standalone runs (e.g. `node src/worker/stockWorker.js`).
  const workerId =
    process.env.WORKER_ID ||
    `worker_${Math.random().toString(36).substr(2, 9)}`;

  const worker = new StockWorker(workerId);

  try {
    const connected = await worker.connect();
    if (!connected) {
      logger.error('Failed to connect to RabbitMQ. Exiting...');
      process.exit(1);
    }

    await worker.start();

    process.on('SIGINT', async () => {
      logger.info(`[${workerId}] Received SIGINT`);
      await worker.shutdown();
      process.exit(0);
    });

    process.on('SIGTERM', async () => {
      logger.info(`[${workerId}] Received SIGTERM`);
      await worker.shutdown();
      process.exit(0);
    });

  } catch (error) {
    logger.error(`Fatal error: ${error.message}`);
    process.exit(1);
  }
};

if (import.meta.url === `file://${process.argv[1]}`) {
  main();
}

export default StockWorker;