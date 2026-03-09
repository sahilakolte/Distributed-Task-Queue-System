/**
 * Express application for the API Gateway.
 */
import express from 'express';
import cors from 'cors';
import settings from '../config/settings.js';
import createLogger from '../utils/logger.js';
import RabbitMQClient from './queue/rabbitmqClient.js';
import priceRoutes, { setRabbitMQClient } from './routes/priceRoutes.js';

const logger = createLogger('gateway');

// Create Express app
const app = express();

// Middleware
app.use(cors());
app.use(express.json());
app.use(express.urlencoded({ extended: true }));

// Request logging middleware
app.use((req, res, next) => {
  logger.info(`${req.method} ${req.path}`);
  next();
});

// Routes
app.use('/', priceRoutes);

// Error handling middleware
app.use((err, req, res, next) => {
  logger.error(`Error: ${err.message}`);
  res.status(500).json({
    status: 'error',
    message: 'Internal server error'
  });
});

// Initialize RabbitMQ
const rabbitmqClient = new RabbitMQClient();
setRabbitMQClient(rabbitmqClient);

/**
 * Start the server
 */
const startServer = async () => {
  try {
    // Connect to RabbitMQ
    logger.info('Initializing RabbitMQ connection...');
    const connected = await rabbitmqClient.connect();
    
    if (!connected) {
      logger.error('Failed to connect to RabbitMQ. Server will start but may not function properly.');
    }

    // Start Express server
    app.listen(settings.gateway.port, settings.gateway.host, () => {
      logger.info('='.repeat(60));
      logger.info('Starting API Gateway Service');
      logger.info(`Gateway running on ${settings.gateway.host}:${settings.gateway.port}`);
      logger.info(`RabbitMQ connection: ${settings.rabbitmq.host}:${settings.rabbitmq.port}`);
      logger.info(`Queue name: ${settings.rabbitmq.queueName}`);
      logger.info('='.repeat(60));
    });

    // Graceful shutdown
    process.on('SIGINT', async () => {
      logger.info('Shutting down gracefully...');
      await rabbitmqClient.close();
      process.exit(0);
    });

    process.on('SIGTERM', async () => {
      logger.info('Shutting down gracefully...');
      await rabbitmqClient.close();
      process.exit(0);
    });

  } catch (error) {
    logger.error(`Failed to start server: ${error.message}`);
    process.exit(1);
  }
};

// Start the server
startServer();

export default app;