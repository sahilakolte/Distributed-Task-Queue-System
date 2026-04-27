"""
Stock Price Worker (Python) - Fetches real stock prices using Finnhub API
"""
import os
import json
import time
import logging
import pika
import requests
from datetime import datetime
from colorlog import ColoredFormatter

# Configure colored logging
def setup_logger(name='worker'):
    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)
    
    handler = logging.StreamHandler()
    formatter = ColoredFormatter(
        "%(log_color)s%(asctime)s - %(name)s - %(levelname)s - %(message)s%(reset)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        log_colors={
            'DEBUG': 'cyan',
            'INFO': 'green',
            'WARNING': 'yellow',
            'ERROR': 'red',
            'CRITICAL': 'red,bg_white',
        }
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    
    return logger

logger = setup_logger()


class StockWorker:
    """Worker that fetches stock prices using Finnhub API and processes RabbitMQ messages"""
    
    def __init__(self, worker_id=None):
        self.worker_id = worker_id or os.getenv('WORKER_ID', f'worker_python_{int(time.time())}')
        self.connection = None
        self.channel = None
        
        # Finnhub API settings
        self.finnhub_api_key = os.getenv('FINNHUB_API_KEY')
        if not self.finnhub_api_key:
            logger.warning("FINNHUB_API_KEY not set! Get free key at https://finnhub.io/")
            logger.warning("Worker will fail to fetch prices without API key")
        
        self.finnhub_base_url = "https://finnhub.io/api/v1"
        
        # RabbitMQ settings
        self.rabbitmq_host = os.getenv('RABBITMQ_HOST', 'localhost')
        self.rabbitmq_port = int(os.getenv('RABBITMQ_PORT', '5672'))
        self.rabbitmq_user = os.getenv('RABBITMQ_USER', 'admin')
        self.rabbitmq_password = os.getenv('RABBITMQ_PASSWORD', 'admin123')
        self.queue_name = os.getenv('RABBITMQ_QUEUE_NAME', 'stock_price_requests')
        self.results_queue_name = os.getenv('RABBITMQ_RESULTS_QUEUE_NAME', 'stock_price_results')
        
        # Statistics
        self.processed_count = 0
        self.failed_count = 0
        
    def connect(self):
        """Establish connection to RabbitMQ"""
        try:
            credentials = pika.PlainCredentials(self.rabbitmq_user, self.rabbitmq_password)
            parameters = pika.ConnectionParameters(
                host=self.rabbitmq_host,
                port=self.rabbitmq_port,
                credentials=credentials,
                heartbeat=600,
                blocked_connection_timeout=300
            )
            
            self.connection = pika.BlockingConnection(parameters)
            self.channel = self.connection.channel()
            
            # Declare queues
            self.channel.queue_declare(queue=self.queue_name, durable=True)
            self.channel.queue_declare(queue=self.results_queue_name, durable=True)
            
            # Set prefetch to 1 - process one message at a time
            self.channel.basic_qos(prefetch_count=1)
            
            logger.info(f"[{self.worker_id}] Connected to RabbitMQ at {self.rabbitmq_host}:{self.rabbitmq_port}")
            logger.info(f"[{self.worker_id}] Listening on queue: {self.queue_name}")
            logger.info(f"[{self.worker_id}] Publishing results to: {self.results_queue_name}")
            logger.info(f"[{self.worker_id}] Using Finnhub API for REAL stock prices")
            
            if self.finnhub_api_key:
                logger.info(f"[{self.worker_id}] ✓ Finnhub API key configured")
            else:
                logger.error(f"[{self.worker_id}] ✗ Finnhub API key NOT configured!")
            
            return True
            
        except Exception as e:
            logger.error(f"[{self.worker_id}] Failed to connect to RabbitMQ: {e}")
            return False
    
    def fetch_stock_price(self, ticker):
        """
        Fetch real-time stock price using Finnhub API
        
        Args:
            ticker (str): Stock ticker symbol
            
        Returns:
            dict: Price data with success status
        """
        if not self.finnhub_api_key:
            logger.error(f"[{self.worker_id}] Cannot fetch {ticker}: No Finnhub API key")
            return {
                'success': False,
                'ticker': ticker,
                'error': 'Finnhub API key not configured',
                'timestamp': datetime.utcnow().isoformat()
            }
        
        try:
            logger.info(f"[{self.worker_id}] Fetching price for {ticker} using Finnhub API...")
            
            start_time = time.time()
            
            # Finnhub Quote endpoint
            url = f"{self.finnhub_base_url}/quote"
            params = {
                'symbol': ticker,
                'token': self.finnhub_api_key
            }
            
            # Make API request
            response = requests.get(url, params=params, timeout=10)
            response.raise_for_status()
            
            data = response.json()
            
            processing_time = int((time.time() - start_time) * 1000)  # in milliseconds
            
            # Finnhub returns:
            # {
            #   "c": current_price,
            #   "h": high,
            #   "l": low,
            #   "o": open,
            #   "pc": previous_close,
            #   "t": timestamp
            # }
            
            current_price = data.get('c')
            
            if current_price and current_price > 0:
                price = round(float(current_price), 2)
                
                # Additional info
                high = round(float(data.get('h', 0)), 2)
                low = round(float(data.get('l', 0)), 2)
                open_price = round(float(data.get('o', 0)), 2)
                previous_close = round(float(data.get('pc', 0)), 2)
                
                # Calculate change
                change = round(price - previous_close, 2) if previous_close else 0
                change_percent = round((change / previous_close * 100), 2) if previous_close else 0
                
                logger.info(
                    f"[{self.worker_id}] ✓ {ticker}: ${price} USD "
                    f"(Change: {change:+.2f}, {change_percent:+.2f}%) "
                    f"(took {processing_time}ms)"
                )
                
                return {
                    'success': True,
                    'ticker': ticker,
                    'price': price,
                    'currency': 'USD',
                    'high': high,
                    'low': low,
                    'open': open_price,
                    'previous_close': previous_close,
                    'change': change,
                    'change_percent': change_percent,
                    'timestamp': datetime.utcnow().isoformat(),
                    'source': 'Finnhub API',
                    'processing_time_ms': processing_time
                }
            else:
                logger.warning(f"[{self.worker_id}] Invalid price data for {ticker}")
                return {
                    'success': False,
                    'ticker': ticker,
                    'error': 'No valid price data returned',
                    'timestamp': datetime.utcnow().isoformat()
                }
                
        except requests.exceptions.HTTPError as e:
            if e.response.status_code == 429:
                error_msg = 'API rate limit exceeded'
            elif e.response.status_code == 401:
                error_msg = 'Invalid API key'
            else:
                error_msg = f'HTTP error: {e.response.status_code}'
            
            logger.error(f"[{self.worker_id}] Error fetching {ticker}: {error_msg}")
            return {
                'success': False,
                'ticker': ticker,
                'error': error_msg,
                'timestamp': datetime.utcnow().isoformat()
            }
            
        except Exception as e:
            logger.error(f"[{self.worker_id}] Error fetching price for {ticker}: {e}")
            return {
                'success': False,
                'ticker': ticker,
                'error': str(e),
                'timestamp': datetime.utcnow().isoformat()
            }
    
    def publish_result(self, result):
        """
        Publish result to results queue
        
        Args:
            result (dict): Result data to publish
        """
        try:
            message_body = json.dumps(result)
            
            self.channel.basic_publish(
                exchange='',
                routing_key=self.results_queue_name,
                body=message_body,
                properties=pika.BasicProperties(
                    delivery_mode=2,  # Persistent
                    content_type='application/json'
                )
            )
            
            logger.info(f"[{self.worker_id}] Published result for {result['ticker']} to results queue")
            
        except Exception as e:
            logger.error(f"[{self.worker_id}] Failed to publish result: {e}")
    
    def process_message(self, ch, method, properties, body):
        """
        Process a single message from the queue
        
        Args:
            ch: Channel
            method: Delivery method
            properties: Message properties
            body: Message body
        """
        try:
            # Parse request
            request = json.loads(body)
            request_id = request.get('request_id', 'unknown')
            ticker = request.get('ticker')
            client_id = request.get('client_id', 'unknown')
            timestamp = request.get('timestamp')
            
            logger.info(f"[{self.worker_id}] Processing request {request_id} for {ticker} (client: {client_id})")
            
            # Fetch stock price
            price_data = self.fetch_stock_price(ticker)
            
            # Prepare result
            result = {
                'request_id': request_id,
                'ticker': ticker,
                'client_id': client_id,
                'worker_id': self.worker_id,
                'request_timestamp': timestamp,
                'processed_at': datetime.utcnow().isoformat(),
                **price_data
            }
            
            # Publish result
            self.publish_result(result)
            
            # Acknowledge message
            ch.basic_ack(delivery_tag=method.delivery_tag)
            self.processed_count += 1
            
            status_emoji = "✅" if price_data.get('success') else "❌"
            price_str = f"${price_data.get('price', 'N/A')}" if price_data.get('success') else "FAILED"
            
            logger.info(
                f"[{self.worker_id}] {status_emoji} Completed {request_id} | {ticker}: {price_str} | "
                f"Total: {self.processed_count} processed, {self.failed_count} failed"
            )
            
        except Exception as e:
            logger.error(f"[{self.worker_id}] ❌ Error processing message: {e}")
            
            # Reject and requeue the message
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
            self.failed_count += 1
    
    def start(self):
        """Start consuming messages"""
        try:
            logger.info(f"[{self.worker_id}] Starting to consume messages...")
            
            self.channel.basic_consume(
                queue=self.queue_name,
                on_message_callback=self.process_message
            )
            
            logger.info(f"[{self.worker_id}] ✓ Worker is running and waiting for messages")
            logger.info(f"[{self.worker_id}] Press Ctrl+C to stop")
            
            self.channel.start_consuming()
            
        except KeyboardInterrupt:
            logger.info(f"[{self.worker_id}] Received keyboard interrupt")
            self.shutdown()
        except Exception as e:
            logger.error(f"[{self.worker_id}] Error starting consumer: {e}")
            raise
    
    def print_stats(self):
        """Print worker statistics"""
        logger.info("=" * 60)
        logger.info(f"[{self.worker_id}] Worker Statistics")
        logger.info("=" * 60)
        logger.info(f"Total Processed: {self.processed_count}")
        logger.info(f"Total Failed: {self.failed_count}")
        
        total = self.processed_count + self.failed_count
        if total > 0:
            success_rate = (self.processed_count / total) * 100
            logger.info(f"Success Rate: {success_rate:.2f}%")
        
        logger.info("=" * 60)
    
    def shutdown(self):
        """Graceful shutdown"""
        try:
            logger.info(f"[{self.worker_id}] Shutting down...")
            
            self.print_stats()
            
            if self.channel:
                self.channel.stop_consuming()
                self.channel.close()
            
            if self.connection:
                self.connection.close()
            
            logger.info(f"[{self.worker_id}] Shutdown complete")
            
        except Exception as e:
            logger.error(f"[{self.worker_id}] Error during shutdown: {e}")


def main():
    """Main entry point"""
    worker_id = os.getenv('WORKER_ID', f'worker_python_{int(time.time())}')
    worker = StockWorker(worker_id)
    
    try:
        # Connect to RabbitMQ
        connected = worker.connect()
        if not connected:
            logger.error("Failed to connect to RabbitMQ. Exiting...")
            exit(1)
        
        # Start consuming
        worker.start()
        
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        exit(1)


if __name__ == "__main__":
    main()