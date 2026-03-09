/**
 * Multi-client simulator for load testing the API Gateway.
 */
import StockPriceClient from './client.js';
import settings from '../config/settings.js';
import createLogger from '../utils/logger.js';

const logger = createLogger('simulator');

class ClientSimulator {
  /**
   * Initialize the simulator
   * @param {number} numClients - Number of concurrent clients
   * @param {string} gatewayUrl - URL of the API Gateway
   * @param {number} requestInterval - Time between requests per client (ms)
   * @param {number} duration - Duration to run simulation (ms)
   */
  constructor(numClients, gatewayUrl, requestInterval, duration) {
    this.numClients = numClients;
    this.gatewayUrl = gatewayUrl;
    this.requestInterval = requestInterval;
    this.duration = duration;
    this.clients = [];
  }

  /**
   * Create client instances
   */
  createClients() {
    logger.info(`Creating ${this.numClients} client instances...`);

    for (let i = 1; i <= this.numClients; i++) {
      const clientId = `client_${i}`;
      const client = new StockPriceClient(clientId, this.gatewayUrl);
      this.clients.push(client);
    }

    logger.info(`Created ${this.clients.length} clients`);
  }

  /**
   * Run the simulation with all clients concurrently
   */
  async runSimulation() {
    logger.info('='.repeat(80));
    logger.info('Starting Client Simulation');
    logger.info(`Number of clients: ${this.numClients}`);
    logger.info(`Gateway URL: ${this.gatewayUrl}`);
    logger.info(`Request interval: ${this.requestInterval / 1000}s per client`);
    logger.info(`Duration: ${this.duration / 1000}s`);
    logger.info(`Expected total requests: ~${Math.floor(this.numClients * this.duration / this.requestInterval)}`);
    logger.info('='.repeat(80));

    const startTime = Date.now();

    // Run all clients concurrently
    const clientPromises = this.clients.map(client =>
      client.runContinuous(this.duration, this.requestInterval)
    );

    await Promise.all(clientPromises);

    const endTime = Date.now();
    const elapsedTime = (endTime - startTime) / 1000;

    // Print statistics
    this.printStatistics(elapsedTime);
  }

  /**
   * Print simulation statistics
   * @param {number} elapsedTime - Total elapsed time in seconds
   */
  printStatistics(elapsedTime) {
    logger.info('='.repeat(80));
    logger.info('Simulation Complete');
    logger.info('='.repeat(80));

    let totalRequests = 0;
    let totalSuccessful = 0;
    let totalFailed = 0;

    console.log('\nClient Statistics:');
    console.log('-'.repeat(80));
    console.log(
      'Client ID'.padEnd(15) +
      'Sent'.padEnd(10) +
      'Success'.padEnd(10) +
      'Failed'.padEnd(10) +
      'Success Rate'.padEnd(15)
    );
    console.log('-'.repeat(80));

    this.clients.forEach(client => {
      const stats = client.getStats();
      console.log(
        stats.client_id.padEnd(15) +
        stats.requests_sent.toString().padEnd(10) +
        stats.successful_requests.toString().padEnd(10) +
        stats.failed_requests.toString().padEnd(10) +
        stats.success_rate.padEnd(15)
      );

      totalRequests += stats.requests_sent;
      totalSuccessful += stats.successful_requests;
      totalFailed += stats.failed_requests;
    });

    console.log('-'.repeat(80));
    
    const overallSuccessRate = totalRequests > 0
      ? ((totalSuccessful / totalRequests) * 100).toFixed(2)
      : '0.00';
    
    console.log(
      'TOTAL'.padEnd(15) +
      totalRequests.toString().padEnd(10) +
      totalSuccessful.toString().padEnd(10) +
      totalFailed.toString().padEnd(10) +
      `${overallSuccessRate}%`
    );

    console.log('\nOverall Statistics:');
    console.log('-'.repeat(80));
    console.log(`Total Duration: ${elapsedTime.toFixed(2)}s`);
    console.log(`Total Requests: ${totalRequests}`);
    console.log(`Requests/Second: ${(totalRequests / elapsedTime).toFixed(2)}`);
    console.log(`Success Rate: ${overallSuccessRate}%`);
    console.log('='.repeat(80));
  }
}

/**
 * Main entry point
 */
const main = async () => {
  // Parse command line arguments
  const args = process.argv.slice(2);
  const getArg = (flag, defaultValue) => {
    const index = args.indexOf(flag);
    return index !== -1 && args[index + 1] ? args[index + 1] : defaultValue;
  };

  const numClients = parseInt(getArg('--num-clients', settings.client.numClients), 10);
  const gatewayUrl = getArg('--gateway-url', `http://localhost:${settings.gateway.port}`);
  const interval = parseInt(getArg('--interval', settings.client.requestInterval), 10);
  const duration = parseInt(getArg('--duration', settings.client.simulationDuration), 10);

  // Create and run simulator
  const simulator = new ClientSimulator(numClients, gatewayUrl, interval, duration);
  simulator.createClients();
  await simulator.runSimulation();
};

// Run if this is the main module
if (import.meta.url === `file://${process.argv[1]}`) {
  main().catch(error => {
    logger.error(`Fatal error: ${error.message}`);
    process.exit(1);
  });
}

export default ClientSimulator;