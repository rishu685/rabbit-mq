# RabbitMQ Consumer Worker with Socket.IO

A Node.js application that demonstrates event-driven architecture by consuming messages from RabbitMQ and pushing real-time updates to connected web clients using Socket.IO.

## 🚀 Features

- **RabbitMQ Integration**: Robust message consumer with automatic reconnection
- **Real-time Communication**: WebSocket-based updates using Socket.IO
- **Event-Driven Architecture**: Loosely coupled, scalable design
- **Resilient Connection Handling**: Graceful error recovery and reconnection
- **Live Dashboard**: Beautiful web interface showing real-time message flow
- **Test Message Publisher**: Built-in tool for testing and demonstration
- **Docker Support**: Easy development setup with docker-compose
- **Health Monitoring**: Built-in health checks and status endpoints

## 🏗️ Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Publishers    │    │   RabbitMQ      │    │   Node.js App   │
│                 │───▶│   Exchange      │───▶│                 │
│ • Test Script   │    │   • Queue       │    │ • Consumer      │
│ • Other Apps    │    │   • Routing     │    │ • Socket.IO     │
└─────────────────┘    └─────────────────┘    └─────────────────┘
                                                       │
                                                       ▼
                                              ┌─────────────────┐
                                              │   Web Clients   │
                                              │                 │
                                              │ • Real-time UI  │
                                              │ • Live Updates  │
                                              └─────────────────┘
```

## 📋 Table of Contents

- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Installation](#installation)
- [Configuration](#configuration)
- [Usage](#usage)
- [Testing](#testing)
- [API Endpoints](#api-endpoints)
- [Project Structure](#project-structure)
- [Docker Setup](#docker-setup)
- [Production Deployment](#production-deployment)
- [Troubleshooting](#troubleshooting)

## 🔧 Prerequisites

- **Node.js** (v14 or higher)
- **npm** or **yarn**
- **RabbitMQ** server (local or remote)
- **Docker** (optional, for easy RabbitMQ setup)

## ⚡ Quick Start

### 1. Clone and Install Dependencies

```bash
# Navigate to project directory
cd "rabbit chatbot"

# Install dependencies
npm install
```

### 2. Start RabbitMQ (Choose Option A or B)

#### Option A: Using Docker (Recommended)
```bash
# Start RabbitMQ with management UI
docker-compose up -d rabbitmq

# Access RabbitMQ Management UI at http://localhost:15672
# Default credentials: admin/admin123
```

#### Option B: Local Installation
```bash
# macOS with Homebrew
brew install rabbitmq
brew services start rabbitmq

# Ubuntu/Debian
sudo apt-get install rabbitmq-server
sudo systemctl start rabbitmq-server

# Windows - Download from https://www.rabbitmq.com/download.html
```

### 3. Configure Environment

```bash
# Copy environment template
cp .env.example .env

# Edit configuration if needed
nano .env
```

### 4. Start the Application

```bash
# Start the server
npm start

# Or use nodemon for development
npm run dev
```

### 5. Open the Dashboard

Visit **http://localhost:3000** to see the real-time dashboard.

### 6. Test with Messages

```bash
# Send test messages in another terminal
node test-publisher.js

# Or send a burst of messages
node test-publisher.js --burst --count=10
```

## 📦 Installation

### Detailed Installation Steps

```bash
# 1. Install Node.js dependencies
npm install

# 2. Create environment file from template
cp .env.example .env

# 3. Start RabbitMQ (if using Docker)
docker-compose up -d

# 4. Verify RabbitMQ is running
docker-compose logs rabbitmq

# 5. Start the application
npm start
```

### Development Setup

```bash
# Install development dependencies
npm install

# Start in development mode with auto-reload
npm run dev

# Run with specific configuration
NODE_ENV=development npm start
```

## ⚙️ Configuration

### Environment Variables (.env)

```bash
# Server Configuration
PORT=3000                          # Server port
NODE_ENV=development               # Environment

# RabbitMQ Configuration
RABBITMQ_URL=amqp://localhost:5672            # RabbitMQ connection URL
RABBITMQ_EXCHANGE=notifications               # Exchange name
RABBITMQ_QUEUE=realtime_updates               # Queue name
RABBITMQ_ROUTING_KEY=update.#                 # Routing pattern
RABBITMQ_RETRY_ATTEMPTS=5                     # Connection retry attempts
RABBITMQ_RETRY_DELAY=5000                     # Retry delay in ms

# For production with authentication:
# RABBITMQ_URL=amqp://username:password@host:port/vhost
```

### RabbitMQ Exchange and Queue Setup

The application automatically creates:
- **Exchange**: `notifications` (topic exchange)
- **Queue**: `realtime_updates` (durable queue)
- **Binding**: Queue bound with routing key `update.#`

## 🎯 Usage

### Starting the Server

```bash
# Production mode
npm start

# Development mode with auto-reload
npm run dev

# With custom port
PORT=8080 npm start
```

### Accessing the Dashboard

1. Open **http://localhost:3000** in your browser
2. You'll see the real-time dashboard with:
   - Connection status indicators
   - Live message feed from RabbitMQ
   - Socket.IO event log
   - Statistics and metrics
   - Control buttons

### Sending Test Messages

```bash
# Send 5 messages with 1-second intervals (default)
node test-publisher.js

# Send 10 messages with custom interval
node test-publisher.js --count=10 --interval=2000

# Send rapid burst of messages
node test-publisher.js --burst --count=20
```

### Message Flow

1. **Publisher** sends message to RabbitMQ exchange
2. **RabbitMQ** routes message to queue based on routing key
3. **Consumer** (this app) receives and processes the message
4. **Socket.IO** broadcasts processed message to all connected clients
5. **Web Dashboard** displays the message in real-time

## 🧪 Testing

### Manual Testing

1. **Start the server**: `npm start`
2. **Open dashboard**: http://localhost:3000
3. **Send test messages**: `node test-publisher.js`
4. **Verify real-time updates** appear in the dashboard

### Testing Different Scenarios

```bash
# Test connection resilience (stop/start RabbitMQ while app is running)
docker-compose stop rabbitmq
# Watch the dashboard show disconnection
docker-compose start rabbitmq
# Watch automatic reconnection

# Test high message volume
node test-publisher.js --burst --count=100

# Test different message types
node test-publisher.js --count=20 --interval=500
```

### Integration Testing

```bash
# Check health endpoint
curl http://localhost:3000/health

# Check client count
curl http://localhost:3000/api/clients

# Monitor RabbitMQ management UI
open http://localhost:15672
```

## 🔌 API Endpoints

### Health Check
```
GET /health
```
Returns server status, RabbitMQ connection status, and connected clients count.

### Client Information
```
GET /api/clients
```
Returns information about connected Socket.IO clients.

### Dashboard
```
GET /
```
Serves the real-time dashboard web interface.

## 📁 Project Structure

```
rabbit chatbot/
├── server.js                 # Main application entry point
├── package.json              # Dependencies and scripts
├── .env.example              # Environment configuration template
├── .gitignore                # Git ignore rules
├── docker-compose.yml        # Docker services configuration
├── test-publisher.js         # Test message publisher script
├── README.md                 # This documentation
├── docker/
│   └── rabbitmq.conf         # RabbitMQ configuration
├── public/
│   └── index.html            # Real-time dashboard web interface
└── src/
    └── services/
        └── rabbitmq-service.js # RabbitMQ connection and consumer logic
```

## 🐳 Docker Setup

### Using Docker Compose

```bash
# Start RabbitMQ only
docker-compose up -d rabbitmq

# Start RabbitMQ + Redis (optional)
docker-compose --profile with-redis up -d

# View logs
docker-compose logs -f rabbitmq

# Stop services
docker-compose down

# Remove volumes (reset data)
docker-compose down -v
```

### RabbitMQ Management UI

- **URL**: http://localhost:15672
- **Username**: admin
- **Password**: admin123

### Redis (Optional)

If you need Redis for session storage or caching:

```bash
docker-compose --profile with-redis up -d
```

## 🚀 Production Deployment

### Environment Configuration

```bash
# Production environment variables
NODE_ENV=production
PORT=3000

# RabbitMQ with authentication
RABBITMQ_URL=amqp://username:password@your-rabbitmq-host:5672/vhost

# Optimized retry settings
RABBITMQ_RETRY_ATTEMPTS=10
RABBITMQ_RETRY_DELAY=3000
```

### Process Management

```bash
# Using PM2 (recommended)
npm install -g pm2
pm2 start server.js --name "rabbitmq-worker"
pm2 startup
pm2 save

# Using systemd
sudo systemctl enable rabbitmq-worker
sudo systemctl start rabbitmq-worker
```

### Security Considerations

1. **Use authentication** for RabbitMQ in production
2. **Configure CORS** properly for Socket.IO
3. **Use HTTPS** with SSL certificates
4. **Set proper firewall rules**
5. **Monitor logs** and set up alerting

## 🔍 Troubleshooting

### Common Issues

#### RabbitMQ Connection Failed
```bash
# Check if RabbitMQ is running
docker-compose ps rabbitmq

# Check RabbitMQ logs
docker-compose logs rabbitmq

# Verify connection URL
echo $RABBITMQ_URL
```

#### Port Already in Use
```bash
# Check what's using the port
lsof -i :3000

# Kill the process or use different port
PORT=3001 npm start
```

#### Messages Not Appearing
1. **Check RabbitMQ Management UI**: Verify exchange and queue exist
2. **Check routing key**: Ensure it matches the binding pattern
3. **Check consumer connection**: Look for connection errors in server logs
4. **Test message publishing**: Use test-publisher.js to verify

#### WebSocket Connection Issues
1. **Check browser console**: Look for Socket.IO connection errors
2. **Verify CORS settings**: Ensure proper origins are allowed
3. **Check firewall**: Ensure WebSocket ports are open
4. **Test with different browser**: Rule out browser-specific issues

### Debug Mode

```bash
# Enable debug logging
DEBUG=* npm start

# RabbitMQ specific debugging
DEBUG=amqplib* npm start

# Socket.IO debugging
DEBUG=socket.io* npm start
```

### Logs and Monitoring

```bash
# View real-time logs
npm start | tee app.log

# Monitor with PM2
pm2 logs rabbitmq-worker

# Monitor RabbitMQ
docker-compose exec rabbitmq rabbitmq-diagnostics status
```

## 📚 Learning Objectives Demonstrated

This project demonstrates:

✅ **Node.js Backend Development**
- Express.js server setup and middleware
- Environment configuration and error handling
- Graceful shutdown and process management

✅ **Message Queues (RabbitMQ)**
- Exchange and queue configuration
- Message consumption with acknowledgment
- Error handling and connection resilience

✅ **Event-Driven Architecture**
- Loose coupling between components
- Asynchronous message processing
- Scalable design patterns

✅ **Real-time Communication (WebSockets)**
- Socket.IO integration and event handling
- Broadcasting to multiple clients
- Connection state management

## 🤝 Contributing

Feel free to submit issues and enhancement requests!

## 📄 License

MIT License - feel free to use this project for learning and development.