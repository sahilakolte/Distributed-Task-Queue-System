/**
 * Results Consumer - Listens for stock price results and logs them
 */
import amqp from 'amqplib';
import fs from 'fs';
import path from 'path';
import settings from '../config/settings.js';
import createLogger from '../utils/logger.js';

const logger = createLogger('results-consumer');

class ResultsConsumer {
  constructor(logFile = null) {
    this.connection = null;
    this.channel = null;
    this.resultsQueueName = settings.rabbitmq.resultsQueueName;
    this.logFile = logFile || settings.client.resultsLogFile;
    this.resultsReceived = 0;
    
    // Create logs directory if it doesn't exist
    const logsDir = path.dirname(this.logFile);
    if (!fs.existsSync(logsDir) && logsDir !== '.') {
      fs.mkdirSync(logsDir, { recursive: true });
    }
  }

  /**
   * Connect to RabbitMQ
   */
  async connect() {
    try {
      this.connection = await amqp.connect(settings.rabbitmq.url);
      this.channel = await this.connection.createChannel();

      // Assert results queue exists
      await this.channel.assertQueue(this.resultsQueueName, { durable: true });

      logger.info('Connected to RabbitMQ');
      logger.info(`Listening for results on queue: ${this.resultsQueueName}`);
      logger.info(`Logging results to: ${this.logFile}`);

      // Write header to log file
      this.writeLogHeader();

      return true;
    } catch (error) {
      logger.error(`Failed to connect to RabbitMQ: ${error.message}`);
      return false;
    }
  }

  /**
   * Write header to log file
   */
  writeLogHeader() {
    const header = 
      '\n' +
      '='.repeat(100) + '\n' +
      `Stock Price Results - Started at ${new Date().toISOString()}\n` +
      '='.repeat(100) + '\n' +
      'Timestamp'.padEnd(28) + 
      'Request ID'.padEnd(18) + 
      'Client ID'.padEnd(15) + 
      'Ticker'.padEnd(8) + 
      'Price'.padEnd(12) + 
      'Source'.padEnd(20) + '\n' +
      '-'.repeat(100) + '\n';

    fs.appendFileSync(this.logFile, header);
  }

  /**
   * Format and log result
   */
  logResult(result) {
    const {
      request_id,
      ticker,
      client_id,
      price,
      currency = 'USD',
      source,
      processed_at,
      success
    } = result;

    // Console output with colors
    if (success) {
      logger.info(
        `✓ [${ticker}] $${price} ${currency} | ` +
        `Client: ${client_id} | Request: ${request_id} | Source: ${source}`
      );
    } else {
      logger.error(
        `✗ [${ticker}] FAILED | ` +
        `Client: ${client_id} | Request: ${request_id} | Error: ${result.error}`
      );
    }

    // File output
    const timestamp = new Date(processed_at).toISOString();
    const priceStr = success ? `$${price} ${currency}` : 'FAILED';
    const sourceStr = success ? source : result.error || 'Unknown error';

    const logLine =
      timestamp.padEnd(28) +
      (request_id || 'N/A').padEnd(18) +
      (client_id || 'N/A').padEnd(15) +
      ticker.padEnd(8) +
      priceStr.padEnd(12) +
      sourceStr.padEnd(20) + '\n';

    fs.appendFileSync(this.logFile, logLine);

    // Also write detailed JSON for debugging
    const jsonLog = JSON.stringify(result, null, 2) + '\n' + '-'.repeat(50) + '\n';
    const detailedLogFile = this.logFile.replace('.log', '_detailed.json');
    fs.appendFileSync(detailedLogFile, jsonLog);

    this.resultsReceived++;
  }

  /**
   * Process result message
   */
  async processResult(message) {
    try {
      const result = JSON.parse(message.content.toString());
      this.logResult(result);
      this.channel.ack(message);
    } catch (error) {
      logger.error(`Error processing result: ${error.message}`);
      this.channel.nack(message, false, false); // Don't requeue invalid messages
    }
  }

  /**
   * Start consuming results
   */
  async start() {
    try {
      logger.info('Starting to consume results...');

      await this.channel.consume(this.resultsQueueName, async (message) => {
        if (message) {
          await this.processResult(message);
        }
      });

      logger.info('Results consumer is running');
      logger.info('Press Ctrl+C to stop');

    } catch (error) {
      logger.error(`Error starting consumer: ${error.message}`);
      throw error;
    }
  }

  /**
   * Print statistics
   */
  printStats() {
    const stats = 
      '\n' +
      '='.repeat(100) + '\n' +
      `Results Consumer Statistics - ${new Date().toISOString()}\n` +
      '='.repeat(100) + '\n' +
      `Total Results Received: ${this.resultsReceived}\n` +
      `Log File: ${this.logFile}\n` +
      '='.repeat(100) + '\n';

    console.log(stats);
    fs.appendFileSync(this.logFile, stats);
  }

  /**
   * Graceful shutdown
   */
  async shutdown() {
    try {
      logger.info('Shutting down results consumer...');
      
      this.printStats();

      if (this.channel) {
        await this.channel.close();
      }
      if (this.connection) {
        await this.connection.close();
      }

      logger.info('Shutdown complete');
    } catch (error) {
      logger.error(`Error during shutdown: ${error.message}`);
    }
  }
}

/**
 * Main entry point
 */
const main = async () => {
  // Parse command line arguments
  const args = process.argv.slice(2);
  const logFile = args.find(arg => arg.startsWith('--log-file='))?.split('=')[1] || 
                  settings.client.resultsLogFile;

  const consumer = new ResultsConsumer(logFile);

  try {
    const connected = await consumer.connect();
    if (!connected) {
      logger.error('Failed to connect to RabbitMQ. Exiting...');
      process.exit(1);
    }

    await consumer.start();

    // Handle graceful shutdown
    process.on('SIGINT', async () => {
      logger.info('Received SIGINT signal');
      await consumer.shutdown();
      process.exit(0);
    });

    process.on('SIGTERM', async () => {
      logger.info('Received SIGTERM signal');
      await consumer.shutdown();
      process.exit(0);
    });

  } catch (error) {
    logger.error(`Fatal error: ${error.message}`);
    process.exit(1);
  }
};

main();

export default ResultsConsumer;