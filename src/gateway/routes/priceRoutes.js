/**
 * API routes for stock price requests.
 */
import express from 'express';
import { randomBytes } from 'crypto';
import { validateStockPriceRequest, StockPriceResponse, HealthCheckResponse } from '../../models/requestModels.js';
import createLogger from '../../utils/logger.js';

const logger = createLogger('routes');
const router = express.Router();

// RabbitMQ client will be injected
let rabbitmqClient = null;

/**
 * Set RabbitMQ client instance
 * @param {RabbitMQClient} client - RabbitMQ client
 */
export const setRabbitMQClient = (client) => {
  rabbitmqClient = client;
};

/**
 * POST /price - Submit stock price request
 */
router.post('/price', async (req, res) => {
  try {
    const requestData = req.body;
    
    logger.info(`Received price request for ticker: ${requestData.ticker} from client: ${requestData.client_id || 'unknown'}`);

    // Validate request
    const { error, value } = validateStockPriceRequest(requestData);
    
    if (error) {
      const errorMessage = error.details.map(d => d.message).join(', ');
      logger.warn(`Validation failed: ${errorMessage}`);
      return res.status(400).json({
        status: 'error',
        message: errorMessage
      });
    }

    // Generate unique request ID
    const requestId = `req_${randomBytes(6).toString('hex')}`;

    // Prepare message for queue
    const message = {
      request_id: requestId,
      ticker: value.ticker,
      client_id: value.client_id || null,
      timestamp: value.timestamp || new Date().toISOString()
    };

    // Publish to RabbitMQ
    const published = await rabbitmqClient.publishMessage(message);

    if (published) {
      logger.info(`Request ${requestId} queued successfully for ticker ${value.ticker}`);
      
      const response = new StockPriceResponse(
        'queued',
        'Request queued successfully',
        requestId,
        value.ticker,
        new Date()
      );

      return res.status(202).json(response);
    } else {
      logger.error(`Failed to queue request ${requestId} for ticker ${value.ticker}`);
      return res.status(503).json({
        status: 'error',
        message: 'Failed to queue request. Please try again later.'
      });
    }
  } catch (error) {
    logger.error(`Error processing request: ${error.message}`);
    return res.status(500).json({
      status: 'error',
      message: 'Internal server error'
    });
  }
});

/**
 * GET /health - Health check endpoint
 */
router.get('/health', (req, res) => {
  const rabbitmqStatus = rabbitmqClient ? rabbitmqClient.isConnected() : false;
  
  const response = new HealthCheckResponse(
    rabbitmqStatus ? 'healthy' : 'degraded',
    'API Gateway',
    rabbitmqStatus
  );

  res.json(response);
});

/**
 * GET / - Root endpoint
 */
router.get('/', (req, res) => {
  res.json({
    service: 'Distributed Task Queue - API Gateway',
    version: '1.0.0',
    status: 'running',
    endpoints: {
      'POST /price': 'Submit stock price request',
      'GET /health': 'Health check',
      'GET /': 'Service information'
    }
  });
});

export default router;