/**
 * Data models and validation schemas for stock price requests.
 */
import Joi from 'joi';
import settings from '../config/settings.js';

/**
 * Stock Price Request Schema
 */
export const stockPriceRequestSchema = Joi.object({
  ticker: Joi.string()
    .uppercase()
    .trim()
    .valid(...settings.stockTickers)
    .required()
    .messages({
      'string.empty': 'Ticker cannot be empty',
      'any.only': `Ticker must be one of: ${settings.stockTickers.join(', ')}`,
      'any.required': 'Ticker is required'
    }),
  
  client_id: Joi.string()
    .trim()
    .optional()
    .allow(null, ''),
  
  timestamp: Joi.date()
    .iso()
    .optional()
    .default(() => new Date())
});

/**
 * Validate stock price request
 * @param {Object} data - Request data
 * @returns {Object} { error, value }
 */
export const validateStockPriceRequest = (data) => {
  return stockPriceRequestSchema.validate(data, { 
    abortEarly: false,
    stripUnknown: true 
  });
};

/**
 * Stock Price Response Model
 * @param {string} status - Status of the request
 * @param {string} message - Human-readable message
 * @param {string} requestId - Unique request identifier
 * @param {string} ticker - Stock ticker
 * @param {Date} queuedAt - Queued timestamp
 */
export class StockPriceResponse {
  constructor(status, message, requestId, ticker, queuedAt) {
    this.status = status;
    this.message = message;
    this.request_id = requestId;
    this.ticker = ticker;
    this.queued_at = queuedAt || new Date();
  }
}

/**
 * Health Check Response Model
 * @param {string} status - Service health status
 * @param {string} service - Service name
 * @param {boolean} rabbitmqConnected - RabbitMQ connection status
 */
export class HealthCheckResponse {
  constructor(status, service, rabbitmqConnected) {
    this.status = status;
    this.service = service;
    this.rabbitmq_connected = rabbitmqConnected;
    this.timestamp = new Date();
  }
}