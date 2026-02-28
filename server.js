require('dotenv').config();
const express = require('express');
const { createServer } = require('http');
const { Server } = require('socket.io');
const cors = require('cors');
const path = require('path');
const { v4: uuidv4 } = require('uuid');

const RabbitMQService = require('./src/services/rabbitmq-service');

class RabbitMQSocketServer {
  constructor() {
    this.app = express();
    this.server = createServer(this.app);
    this.io = new Server(this.server, {
      cors: {
        origin: "*",
        methods: ["GET", "POST"]
      }
    });
    this.connectedClients = new Map();
    this.rabbitMQ = new RabbitMQService();
    
    this.setupMiddleware();
    this.setupRoutes();
    this.setupSocketIO();
    this.initializeRabbitMQ();
  }

  setupMiddleware() {
    this.app.use(cors());
    this.app.use(express.json());
    this.app.use(express.static(path.join(__dirname, 'public')));
  }

  setupRoutes() {
    // Health check endpoint
    this.app.get('/health', (req, res) => {
      res.json({ 
        status: 'OK', 
        timestamp: new Date().toISOString(),
        connectedClients: this.connectedClients.size,
        rabbitMQStatus: this.rabbitMQ.isConnected() ? 'connected' : 'disconnected'
      });
    });

    // Get connected clients count
    this.app.get('/api/clients', (req, res) => {
      res.json({ 
        count: this.connectedClients.size,
        clients: Array.from(this.connectedClients.keys())
      });
    });

    // Serve the main client page
    this.app.get('/', (req, res) => {
      res.sendFile(path.join(__dirname, 'public', 'index.html'));
    });
  }

  setupSocketIO() {
    this.io.on('connection', (socket) => {
      const clientId = uuidv4();
      this.connectedClients.set(clientId, {
        id: clientId,
        socketId: socket.id,
        connectedAt: new Date(),
        lastActivity: new Date()
      });

      console.log(`✅ Client connected: ${clientId} (Socket: ${socket.id})`);
      console.log(`📊 Total connected clients: ${this.connectedClients.size}`);

      // Send welcome message
      socket.emit('connected', {
        clientId,
        message: 'Connected to RabbitMQ Consumer Worker',
        timestamp: new Date().toISOString()
      });

      // Broadcast client count update to all clients
      this.io.emit('clientCount', this.connectedClients.size);

      socket.on('ping', (data) => {
        // Update last activity
        const client = this.connectedClients.get(clientId);
        if (client) {
          client.lastActivity = new Date();
        }
        socket.emit('pong', { ...data, timestamp: new Date().toISOString() });
      });

      socket.on('disconnect', () => {
        this.connectedClients.delete(clientId);
        console.log(`❌ Client disconnected: ${clientId}`);
        console.log(`📊 Total connected clients: ${this.connectedClients.size}`);
        
        // Broadcast updated client count
        this.io.emit('clientCount', this.connectedClients.size);
      });
    });
  }

  async initializeRabbitMQ() {
    try {
      console.log('🐰 Initializing RabbitMQ connection...');
      await this.rabbitMQ.connect();
      
      // Setup message handler
      this.rabbitMQ.onMessage((message) => {
        this.handleRabbitMQMessage(message);
      });

      console.log('✅ RabbitMQ Consumer Worker started successfully!');
    } catch (error) {
      console.error('❌ Failed to initialize RabbitMQ:', error);
      // Continue running for Socket.IO testing even if RabbitMQ fails
    }
  }

  handleRabbitMQMessage(message) {
    try {
      console.log('📨 Received message from RabbitMQ:', message);
      
      // Process the message
      const processedMessage = {
        id: uuidv4(),
        originalMessage: message,
        processedAt: new Date().toISOString(),
        clientCount: this.connectedClients.size
      };

      // Broadcast to all connected clients
      this.io.emit('rabbitMQMessage', processedMessage);
      
      console.log(`📤 Message broadcasted to ${this.connectedClients.size} clients`);
    } catch (error) {
      console.error('❌ Error handling RabbitMQ message:', error);
    }
  }

  start(port = process.env.PORT || 3000) {
    this.server.listen(port, () => {
      console.log(`🚀 Server running on http://localhost:${port}`);
      console.log(`🔌 Socket.IO server ready for connections`);
      console.log(`📡 Ready to consume RabbitMQ messages`);
    });
  }

  async shutdown() {
    console.log('🛑 Shutting down server...');
    
    // Close RabbitMQ connection
    if (this.rabbitMQ) {
      await this.rabbitMQ.disconnect();
    }
    
    // Close Socket.IO connections
    this.io.close();
    
    // Close HTTP server
    this.server.close();
    
    console.log('✅ Server shutdown complete');
  }
}

// Handle graceful shutdown
process.on('SIGTERM', async () => {
  if (global.server) {
    await global.server.shutdown();
    process.exit(0);
  }
});

process.on('SIGINT', async () => {
  if (global.server) {
    await global.server.shutdown();
    process.exit(0);
  }
});

// Start the server
const server = new RabbitMQSocketServer();
global.server = server;
server.start();

module.exports = RabbitMQSocketServer;