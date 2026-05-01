"""
Stock Price Worker (Python) - Fetches real stock prices using Finnhub API.

Each worker instance is identified by WORKER_ID (set via environment variable
injected by docker-compose).  Every log line and every result payload carries
this ID so you can clearly see which worker handled each request.
"""
import os
import json
import time
import logging
import pika
import requests
from datetime import datetime
from colorlog import ColoredFormatter


# ── Logging setup ─────────────────────────────────────────────────────────────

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


# ── Worker class ──────────────────────────────────────────────────────────────

class StockWorker:
    """Fetches stock prices via Finnhub API and processes RabbitMQ messages."""

    def __init__(self, worker_id=None):
        self.worker_id = worker_id or os.getenv('WORKER_ID', f'worker_python_{int(time.time())}')
        self.connection = None
        self.channel = None

        # Finnhub API
        self.finnhub_api_key = os.getenv('FINNHUB_API_KEY')
        if not self.finnhub_api_key:
            logger.warning(f"[{self.worker_id}] FINNHUB_API_KEY not set! Get a free key at https://finnhub.io/")
        self.finnhub_base_url = "https://finnhub.io/api/v1"

        # RabbitMQ
        self.rabbitmq_host     = os.getenv('RABBITMQ_HOST', 'localhost')
        self.rabbitmq_port     = int(os.getenv('RABBITMQ_PORT', '5672'))
        self.rabbitmq_user     = os.getenv('RABBITMQ_USER', 'admin')
        self.rabbitmq_password = os.getenv('RABBITMQ_PASSWORD', 'admin123')
        self.queue_name        = os.getenv('RABBITMQ_QUEUE_NAME', 'stock_price_requests')
        self.results_queue     = os.getenv('RABBITMQ_RESULTS_QUEUE_NAME', 'stock_price_results')

        # Stats
        self.processed_count = 0
        self.failed_count    = 0

    # ── Connection ────────────────────────────────────────────────────────────

    def connect(self):
        """Establish connection to RabbitMQ."""
        try:
            credentials = pika.PlainCredentials(self.rabbitmq_user, self.rabbitmq_password)
            parameters  = pika.ConnectionParameters(
                host=self.rabbitmq_host,
                port=self.rabbitmq_port,
                credentials=credentials,
                heartbeat=600,
                blocked_connection_timeout=300,
            )

            self.connection = pika.BlockingConnection(parameters)
            self.channel    = self.connection.channel()

            self.channel.queue_declare(queue=self.queue_name,    durable=True)
            self.channel.queue_declare(queue=self.results_queue, durable=True)

            # prefetch=1 → RabbitMQ round-robins across all connected workers
            self.channel.basic_qos(prefetch_count=1)

            logger.info(f"[{self.worker_id}] ✓ Connected to RabbitMQ at {self.rabbitmq_host}:{self.rabbitmq_port}")
            logger.info(f"[{self.worker_id}] Listening on queue   : {self.queue_name}")
            logger.info(f"[{self.worker_id}] Publishing results to: {self.results_queue}")

            if self.finnhub_api_key:
                logger.info(f"[{self.worker_id}] ✓ Finnhub API key configured – using REAL prices")
            else:
                logger.error(f"[{self.worker_id}] ✗ Finnhub API key NOT configured!")

            return True

        except Exception as e:
            logger.error(f"[{self.worker_id}] Failed to connect: {e}")
            return False

    # ── Finnhub API call ──────────────────────────────────────────────────────

    def fetch_stock_price(self, ticker):
        """Fetch real-time price from Finnhub."""
        if not self.finnhub_api_key:
            return {
                'success': False,
                'ticker': ticker,
                'error': 'Finnhub API key not configured',
                'timestamp': datetime.utcnow().isoformat(),
            }

        try:
            logger.info(f"[{self.worker_id}] Fetching {ticker} from Finnhub...")
            start = time.time()

            resp = requests.get(
                f"{self.finnhub_base_url}/quote",
                params={'symbol': ticker, 'token': self.finnhub_api_key},
                timeout=10,
            )
            resp.raise_for_status()
            data = resp.json()

            processing_time = int((time.time() - start) * 1000)
            current_price   = data.get('c')

            if current_price and current_price > 0:
                price          = round(float(current_price), 2)
                previous_close = round(float(data.get('pc', 0)), 2)
                change         = round(price - previous_close, 2) if previous_close else 0
                change_pct     = round((change / previous_close * 100), 2) if previous_close else 0

                logger.info(
                    f"[{self.worker_id}] {ticker}: ${price} USD "
                    f"(Δ{change:+.2f} / {change_pct:+.2f}%) "
                    f"in {processing_time}ms"
                )

                return {
                    'success': True,
                    'ticker': ticker,
                    'price': price,
                    'currency': 'USD',
                    'high': round(float(data.get('h', 0)), 2),
                    'low':  round(float(data.get('l', 0)), 2),
                    'open': round(float(data.get('o', 0)), 2),
                    'previous_close': previous_close,
                    'change': change,
                    'change_percent': change_pct,
                    'timestamp': datetime.utcnow().isoformat(),
                    'source': 'Finnhub API',
                    'processing_time_ms': processing_time,
                }
            else:
                logger.warning(f"[{self.worker_id}] Invalid price data for {ticker}")
                return {
                    'success': False,
                    'ticker': ticker,
                    'error': 'No valid price data returned',
                    'timestamp': datetime.utcnow().isoformat(),
                }

        except requests.exceptions.HTTPError as e:
            code = e.response.status_code
            msg  = {429: 'API rate limit exceeded', 401: 'Invalid API key'}.get(code, f'HTTP {code}')
            logger.error(f"[{self.worker_id}] HTTP error for {ticker}: {msg}")
            return {'success': False, 'ticker': ticker, 'error': msg,
                    'timestamp': datetime.utcnow().isoformat()}

        except Exception as e:
            logger.error(f"[{self.worker_id}] Error fetching {ticker}: {e}")
            return {'success': False, 'ticker': ticker, 'error': str(e),
                    'timestamp': datetime.utcnow().isoformat()}

    # ── Message handling ──────────────────────────────────────────────────────

    def publish_result(self, result):
        self.channel.basic_publish(
            exchange='',
            routing_key=self.results_queue,
            body=json.dumps(result),
            properties=pika.BasicProperties(delivery_mode=2, content_type='application/json'),
        )
        logger.info(
            f"[{self.worker_id}] Published result for {result['ticker']} "
            f"(worker_id={result['worker_id']})"
        )

    def process_message(self, ch, method, properties, body):
        try:
            request    = json.loads(body)
            request_id = request.get('request_id', 'unknown')
            ticker     = request.get('ticker')
            client_id  = request.get('client_id', 'unknown')
            timestamp  = request.get('timestamp')

            logger.info(
                f"[{self.worker_id}] Received  request_id={request_id} | "
                f"ticker={ticker} | client={client_id}"
            )

            price_data = self.fetch_stock_price(ticker)

            result = {
                'request_id':        request_id,
                'ticker':            ticker,
                'client_id':         client_id,
                'worker_id':         self.worker_id,   # ← which worker handled this
                'request_timestamp': timestamp,
                'processed_at':      datetime.utcnow().isoformat(),
                **price_data,
            }

            self.publish_result(result)
            ch.basic_ack(delivery_tag=method.delivery_tag)
            self.processed_count += 1

            status = "Success" if price_data.get('success') else "Error"
            price_str = f"${price_data.get('price', 'N/A')}" if price_data.get('success') else "FAILED"

            logger.info(
                f"[{self.worker_id}] {status} Completed request_id={request_id} | "
                f"{ticker}: {price_str} | "
                f"processed={self.processed_count} failed={self.failed_count} "
                f"[responded by {self.worker_id}]"
            )

        except Exception as e:
            logger.error(f"[{self.worker_id}] Error processing message: {e}")
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
            self.failed_count += 1

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    def start(self):
        logger.info(f"[{self.worker_id}] Starting consumer...")
        self.channel.basic_consume(queue=self.queue_name, on_message_callback=self.process_message)
        logger.info(f"[{self.worker_id}] ✓ Ready – waiting for messages")
        try:
            self.channel.start_consuming()
        except KeyboardInterrupt:
            logger.info(f"[{self.worker_id}] Keyboard interrupt received")
            self.shutdown()

    def print_stats(self):
        total = self.processed_count + self.failed_count
        rate  = f"{(self.processed_count / total * 100):.2f}%" if total else "0.00%"
        logger.info("=" * 60)
        logger.info(f"[{self.worker_id}] Statistics")
        logger.info("=" * 60)
        logger.info(f"Processed : {self.processed_count}")
        logger.info(f"Failed    : {self.failed_count}")
        logger.info(f"Success % : {rate}")
        logger.info("=" * 60)

    def shutdown(self):
        logger.info(f"[{self.worker_id}] Shutting down...")
        self.print_stats()
        try:
            if self.channel:
                self.channel.stop_consuming()
                self.channel.close()
            if self.connection:
                self.connection.close()
        except Exception as e:
            logger.error(f"[{self.worker_id}] Error during shutdown: {e}")
        logger.info(f"[{self.worker_id}] Shutdown complete")


# ── Entry point ───────────────────────────────────────────────────────────────

def main():
    worker_id = os.getenv('WORKER_ID', f'worker_python_{int(time.time())}')
    worker    = StockWorker(worker_id)

    if not worker.connect():
        logger.error("Failed to connect to RabbitMQ. Exiting...")
        exit(1)

    worker.start()


if __name__ == "__main__":
    main()