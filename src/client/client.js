/**
 * Individual client for sending stock price requests.
 */
import axios from 'axios';
import settings from '../config/settings.js';
import createLogger from '../utils/logger.js';

const logger = createLogger('client');

class StockPriceClient {
  /**
   * Initialize the client
   * @param {string} clientId - Unique identifier for this client
   * @param {string} gatewayUrl - URL of the API Gateway
   */
  constructor(clientId, gatewayUrl) {
    this.clientId = clientId;
    this.gatewayUrl = gatewayUrl;
    this.endpoint = `${gatewayUrl}/price`;
    this.requestsSent = 0;
    this.successfulRequests = 0;
    this.failedRequests = 0;
  }

  /**
   * Send a stock price request
   * @param {string} ticker - Stock ticker symbol (randomly selected if null)
   * @returns {Promise<boolean>} True if request successful
   */
  async sendRequest(ticker = null) {
    // Select random ticker if not provided
    if (!ticker) {
      ticker = settings.stockTickers[Math.floor(Math.random() * settings.stockTickers.length)];
    }

    const requestData = {
      ticker: ticker,
      client_id: this.clientId,
      timestamp: new Date().toISOString()
    };

    try {
      const response = await axios.post(this.endpoint, requestData, {
        timeout: 10000,
        headers: {
          'Content-Type': 'application/json'
        }
      });

      if (response.status === 202) {
        this.requestsSent++;
        this.successfulRequests++;
        logger.info(
          `[${this.clientId}] Request successful: ${ticker} ` +
          `(Request ID: ${response.data.request_id || 'N/A'})`
        );
        return true;
      } else {
        this.requestsSent++;
        this.failedRequests++;
        logger.error(
          `[${this.clientId}] Request failed: ${ticker} ` +
          `(Status: ${response.status})`
        );
        return false;
      }
    } catch (error) {
      this.requestsSent++;
      this.failedRequests++;
      
      if (error.response) {
        logger.error(
          `[${this.clientId}] Request failed: ${ticker} ` +
          `(Status: ${error.response.status}, Message: ${error.response.data.message || 'Unknown'})`
        );
      } else {
        logger.error(
          `[${this.clientId}] Error sending request for ${ticker}: ${error.message}`
        );
      }
      return false;
    }
  }

  /**
   * Continuously send requests for a specified duration
   * @param {number} duration - Duration in milliseconds
   * @param {number} interval - Time interval between requests in milliseconds
   */
  async runContinuous(duration, interval) {
    logger.info(`[${this.clientId}] Starting continuous requests for ${duration / 1000} seconds`);
    
    const startTime = Date.now();
    const endTime = startTime + duration;

    while (Date.now() < endTime) {
      await this.sendRequest();
      
      // Wait for the interval before next request
      await new Promise(resolve => setTimeout(resolve, interval));
    }

    logger.info(
      `[${this.clientId}] Finished. Total: ${this.requestsSent}, ` +
      `Success: ${this.successfulRequests}, Failed: ${this.failedRequests}`
    );
  }

  /**
   * Get client statistics
   * @returns {Object} Client statistics
   */
  getStats() {
    return {
      client_id: this.clientId,
      requests_sent: this.requestsSent,
      successful_requests: this.successfulRequests,
      failed_requests: this.failedRequests,
      success_rate: this.requestsSent > 0
        ? `${((this.successfulRequests / this.requestsSent) * 100).toFixed(2)}%`
        : '0.00%'
    };
  }
}

export default StockPriceClient;