/**
 * RabbitMQ client for enqueuing stock price requests.
 */
import amqp from 'amqplib';
import settings from '../../config/settings.js';
import createLogger from '../../utils/logger.js';

const logger = createLogger('rabbitmq');

class RabbitMQClient {
  constructor() {
    this.connection = null;
    this.channel = null;
    this.queueName = settings.rabbitmq.queueName;
  }

  /**
   * Establish connection to RabbitMQ
   * @returns {Promise<boolean>} True if connection successful
   */
  async connect() {
    try {
      this.connection = await amqp.connect(settings.rabbitmq.url);
      this.channel = await this.connection.createChannel();

      // Declare queue (idempotent operation)
      await this.channel.assertQueue(this.queueName, {
        durable: true, // Survive RabbitMQ restarts
        arguments: {
          'x-message-ttl': 3600000, // 1 hour TTL for messages
          'x-max-length': 10000 // Maximum queue length
        }
      });

      logger.info(`Connected to RabbitMQ at ${settings.rabbitmq.host}:${settings.rabbitmq.port}`);
      logger.info(`Queue '${this.queueName}' ready`);

      // Handle connection errors
      this.connection.on('error', (err) => {
        logger.error(`RabbitMQ connection error: ${err.message}`);
      });

      this.connection.on('close', () => {
        logger.warn('RabbitMQ connection closed');
      });

      return true;
    } catch (error) {
      logger.error(`Failed to connect to RabbitMQ: ${error.message}`);
      return false;
    }
  }

  /**
   * Check if connection is active
   * @returns {boolean} True if connected
   */
  isConnected() {
    return this.connection !== null && this.channel !== null;
  }

  /**
   * Publish a message to the queue
   * @param {Object} message - Message data
   * @returns {Promise<boolean>} True if published successfully
   */
  async publishMessage(message) {
    try {
      if (!this.isConnected()) {
        logger.warn('Not connected to RabbitMQ. Attempting to reconnect...');
        const connected = await this.connect();
        if (!connected) {
          return false;
        }
      }

      // Add metadata
      message.queued_at = new Date().toISOString();

      // Convert to JSON
      const messageBody = JSON.stringify(message);

      // Publish with persistence
      const sent = this.channel.sendToQueue(
        this.queueName,
        Buffer.from(messageBody),
        {
          persistent: true, // Make message persistent
          contentType: 'application/json',
          timestamp: Date.now()
        }
      );

      if (sent) {
        logger.info(`Published message to queue: ${message.ticker || 'UNKNOWN'}`);
        return true;
      } else {
        logger.warn('Failed to send message to queue (buffer full)');
        return false;
      }
    } catch (error) {
      logger.error(`Failed to publish message: ${error.message}`);
      return false;
    }
  }

  /**
   * Close RabbitMQ connection
   */
  async close() {
    try {
      if (this.channel) {
        await this.channel.close();
      }
      if (this.connection) {
        await this.connection.close();
      }
      logger.info('RabbitMQ connection closed');
    } catch (error) {
      logger.error(`Error closing RabbitMQ connection: ${error.message}`);
    }
  }
}

export default RabbitMQClient;