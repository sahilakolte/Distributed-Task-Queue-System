# Distributed Task Queue System for Stock Price Processing

A small-scale distributed task queue system that processes stock price requests asynchronously using RabbitMQ, Node.js, and Python with real-time data from Finnhub API.

---

## Features

- **Asynchronous Processing**: Non-blocking request/response pattern
- **Real-Time Stock Prices**: Fetches live stock data from Finnhub API
- **Scalable Workers**: Configurable number of Python workers via environment variables
- **Round-Robin Distribution**: RabbitMQ distributes requests evenly across workers
- **Message Persistence**: Reliable message delivery with RabbitMQ durability
- **Comprehensive Logging**: Console output and file-based logging with detailed metrics
- **Containerized Workers**: Docker-based workers for easy deployment
- **Multi-Client Simulation**: Test with configurable concurrent clients

---

## Flow
1. Clients send stock price requests to API Gateway
2. Gateway validates and enqueues to RabbitMQ
3. RabbitMQ distributes requests to workers (round-robin)
4. Workers fetch prices from Finnhub API
5. Workers publish results to results queue
6. Results consumer logs prices to console and files

---

## Prerequisites

- **Node.js** 18+
- **Docker** & **Docker Compose**
- **npm**
- **Finnhub API Key**

---

## Installation

### Step 1: Clone/Download Project

```bash
cd distributed-task-queue
```

### Step 2: Install Node.js Dependencies

```bash
npm install
```

### Step 3: Get Finnhub API Key

1. Go to [https://finnhub.io/register](https://finnhub.io/register)
2. Create free account
3. Login to dashboard
4. Copy your API key

### Step 4: Configure Environment

```bash
# Copy example environment file
cp .env.example .env

# Edit .env file
nano .env
```

Add your Finnhub API key:
```env
FINNHUB_API_KEY=your_actual_api_key_here
NUM_WORKERS=3
```

---

## Configuration

### Environment Variables (.env)

```env
# API Gateway Configuration
GATEWAY_HOST=0.0.0.0
GATEWAY_PORT=8000

# RabbitMQ Configuration
RABBITMQ_HOST=localhost
RABBITMQ_PORT=5672
RABBITMQ_USER=admin
RABBITMQ_PASSWORD=admin123
RABBITMQ_QUEUE_NAME=stock_price_requests
RABBITMQ_RESULTS_QUEUE_NAME=stock_price_results

# Number of worker instances to spawn (round-robin across queue)
NUM_WORKERS=3

# Finnhub API Configuration
FINNHUB_API_KEY=

# Client Simulator Configuration
NUM_CLIENTS=2
REQUEST_INTERVAL=2000
SIMULATION_DURATION=60000

# Logging
LOG_LEVEL=info
NODE_ENV=development

# Results Logging
RESULTS_LOG_FILE=logs/stock_prices.log
```

### Supported Stock Tickers

The system supports these stock symbols:
- **AAPL** (Apple)
- **GOOGL** (Google)
- **MSFT** (Microsoft)
- **AMZN** (Amazon)
- **TSLA** (Tesla)
- **META** (Meta/Facebook)
- **NVDA** (NVIDIA)
- **NFLX** (Netflix)
- **BABA** (Alibaba)
- **V** (Visa)

---

## Running the System

### Complete System Startup

Use **4 terminals** for full visibility:

#### Terminal 1: Start Infrastructure (RabbitMQ + Workers)

```bash
# Build and start RabbitMQ and Workers
docker-compose up -d --build

# View worker logs in real-time
docker-compose logs -f worker
```

#### Terminal 2: Start API Gateway

```bash
npm run start:gateway
```

#### Terminal 3: Start Results Consumer

```bash
npm run start:results
```

#### Terminal 4: Start Client Simulator

```bash
npm run start:clients
```
---

## Monitoring

### RabbitMQ Management UI

**Access:** [http://localhost:15672](http://localhost:15672)

**Login:**
- Username: `admin`
- Password: `admin123`

--- 

## Scaling

### Scale Workers Dynamically

The number of workers is configured in `.env`:

```env
NUM_WORKERS=5  # Run 5 workers
```
---

## Project Structure

```
distributed-task-queue/
│
├── README.md                          
├── package.json                       
├── Dockerfile.worker   
├── docker-compose.yml                 # Docker orchestration
├── .env                              
├── .env.example                      # Environment template
├── .gitignore                        
│
├── worker/                           
│   ├── Dockerfile                    # Worker container image
│   ├── requirements.txt              
│   ├── WorkerManager.js
│   └── stock_worker.py               # Worker implementation
│
├── src/                              # Node.js Source Code
│   ├── gateway/                      # API Gateway
│   │   ├── app.js                    
│   │   ├── routes/
│   │   │   └── priceRoutes.js        
│   │   └── queue/
│   │       └── rabbitmqClient.js    
│   │
│   ├── client/                       # Client Simulator & Results Consumer
│   │   ├── client.js                 
│   │   ├── clientSimulator.js        
│   │   └── resultsConsumer.js        
│   │
│   ├── config/                       # Configuration
│   │   └── settings.js               
│   │
│   ├── models/                      
│   │   └── requestModels.js          
│   │
│   └── utils/                        
│       └── logger.js                 # Winston logging setup
│
└── logs/                             # Log Files (auto-created)
    ├── stock_prices.log              # Formatted results log
    └── stock_prices_detailed.json    # Detailed JSON log

```

---

## Technologies Used

### Backend
- **Node.js 18+** - JavaScript runtime
- **Express.js 4.18** - Web framework
- **Python 3.11** - Worker implementation language

### Message Queue
- **RabbitMQ 3.12** - Message broker
- **AMQP 0-9-1** - Messaging protocol

### Libraries & Tools
- **pika** - Python RabbitMQ client
- **amqplib** - Node.js RabbitMQ client
- **Joi** - Schema validation
- **Winston** - Logging (Node.js)
- **colorlog** - Logging (Python)
- **axios** - HTTP client
- **requests** - Python HTTP client

### External APIs
- **Finnhub API** - Real-time stock prices

### DevOps
- **Docker** - Containerization
- **Docker Compose** - Multi-container orchestration

---

## Quick Start Summary

```bash
# 1. Setup
npm install
cp .env.example .env
# Edit .env and add Finnhub API key

# 2. Start (4 terminals)
# Terminal 1
docker-compose up -d --build && docker-compose logs -f worker

# Terminal 2
npm run start:gateway

# Terminal 3
npm run start:results

# Terminal 4
npm run start:clients

# 3. Monitor
# RabbitMQ UI: http://localhost:15672 (admin/admin123)
```
