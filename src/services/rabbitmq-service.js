const amqp = require('amqplib');

class RabbitMQService {
  constructor() {
    this.connection = null;
    this.channel = null;
    this.isReconnecting = false;
    this.messageHandler = null;
    this.config = {
      url: process.env.RABBITMQ_URL || 'amqp://localhost:5672',
      exchange: process.env.RABBITMQ_EXCHANGE || 'notifications',
      queue: process.env.RABBITMQ_QUEUE || 'realtime_updates',
      routingKey: process.env.RABBITMQ_ROUTING_KEY || 'update.#',
      retryAttempts: parseInt(process.env.RABBITMQ_RETRY_ATTEMPTS) || 5,
      retryDelay: parseInt(process.env.RABBITMQ_RETRY_DELAY) || 5000
    };
    
    console.log('🔧 RabbitMQ Configuration:', {
      url: this.config.url,
      exchange: this.config.exchange,
      queue: this.config.queue,
      routingKey: this.config.routingKey
    });
  }

  async connect(retryAttempt = 1) {
    try {
      console.log(`🔗 Attempting to connect to RabbitMQ (attempt ${retryAttempt}/${this.config.retryAttempts})...`);
      
      // Create connection
      this.connection = await amqp.connect(this.config.url);
      console.log('✅ RabbitMQ connection established');
      
      // Create channel
      this.channel = await this.connection.createChannel();
      console.log('✅ RabbitMQ channel created');
      
      // Setup exchange and queue
      await this.setupExchangeAndQueue();
      
      // Setup error handlers
      this.setupErrorHandlers();
      
      // Start consuming messages
      await this.startConsuming();
      
      console.log('✅ RabbitMQ service initialized successfully');
      return true;
      
    } catch (error) {
      console.error(`❌ RabbitMQ connection attempt ${retryAttempt} failed:`, error.message);
      
      if (retryAttempt < this.config.retryAttempts) {
        console.log(`⏳ Retrying in ${this.config.retryDelay / 1000} seconds...`);
        await this.delay(this.config.retryDelay);
        return this.connect(retryAttempt + 1);
      } else {
        console.error('❌ Maximum retry attempts reached. RabbitMQ connection failed.');
        throw error;
      }
    }
  }

  async setupExchangeAndQueue() {
    try {
      // Assert exchange
      await this.channel.assertExchange(this.config.exchange, 'topic', {
        durable: true
      });
      console.log(`✅ Exchange '${this.config.exchange}' declared`);
      
      // Assert queue
      const queueResult = await this.channel.assertQueue(this.config.queue, {
        durable: true,
        exclusive: false,
        autoDelete: false
      });
      console.log(`✅ Queue '${this.config.queue}' declared`);
      
      // Bind queue to exchange
      await this.channel.bindQueue(
        this.config.queue,
        this.config.exchange,
        this.config.routingKey
      );
      console.log(`✅ Queue bound to exchange with routing key '${this.config.routingKey}'`);
      
      // Set prefetch count for fair dispatch
      await this.channel.prefetch(1);
      
      return queueResult;
    } catch (error) {
      console.error('❌ Error setting up exchange and queue:', error);
      throw error;
    }
  }

  setupErrorHandlers() {
    this.connection.on('error', (error) => {
      console.error('🔥 RabbitMQ connection error:', error);
      this.handleConnectionError();
    });

    this.connection.on('close', () => {
      console.warn('⚠️ RabbitMQ connection closed');
      this.handleConnectionError();
    });

    this.channel.on('error', (error) => {
      console.error('🔥 RabbitMQ channel error:', error);
    });

    this.channel.on('close', () => {
      console.warn('⚠️ RabbitMQ channel closed');
    });
  }

  async handleConnectionError() {
    if (this.isReconnecting) {
      return;
    }
    
    this.isReconnecting = true;
    console.log('🔄 Attempting to reconnect to RabbitMQ...');
    
    try {
      await this.delay(this.config.retryDelay);
      await this.connect();
      this.isReconnecting = false;
      console.log('✅ Successfully reconnected to RabbitMQ');
    } catch (error) {
      this.isReconnecting = false;
      console.error('❌ Failed to reconnect to RabbitMQ:', error);
    }
  }

  async startConsuming() {
    try {
      console.log(`👂 Starting to consume messages from queue '${this.config.queue}'...`);
      
      await this.channel.consume(this.config.queue, (msg) => {
        if (msg) {
          this.processMessage(msg);
        }
      });
      
      console.log(`✅ Consumer started for queue '${this.config.queue}'`);
    } catch (error) {
      console.error('❌ Error starting consumer:', error);
      throw error;
    }
  }

  processMessage(msg) {
    try {
      const content = msg.content.toString();
      const routingKey = msg.fields.routingKey;
      
      console.log(`📨 Processing message with routing key: ${routingKey}`);
      console.log(`📄 Message content: ${content}`);
      
      let parsedMessage;
      try {
        parsedMessage = JSON.parse(content);
      } catch (e) {
        // If it's not JSON, treat as plain text
        parsedMessage = { text: content };
      }
      
      const messageData = {
        content: parsedMessage,
        routingKey: routingKey,
        timestamp: new Date().toISOString(),
        messageId: msg.properties.messageId || 'unknown',
        headers: msg.properties.headers || {}
      };
      
      // Call the message handler if set
      if (this.messageHandler && typeof this.messageHandler === 'function') {
        this.messageHandler(messageData);
      }
      
      // Acknowledge the message
      this.channel.ack(msg);
      console.log('✅ Message acknowledged');
      
    } catch (error) {
      console.error('❌ Error processing message:', error);
      
      // Reject the message and don't requeue to prevent infinite loops
      this.channel.nack(msg, false, false);
    }
  }

  onMessage(handler) {
    if (typeof handler !== 'function') {
      throw new Error('Message handler must be a function');
    }
    this.messageHandler = handler;
    console.log('✅ Message handler registered');
  }

  async publishMessage(routingKey, message) {
    if (!this.channel) {
      throw new Error('RabbitMQ channel not available');
    }
    
    try {
      const messageBuffer = Buffer.from(JSON.stringify(message));
      const published = this.channel.publish(
        this.config.exchange,
        routingKey,
        messageBuffer,
        {
          persistent: true,
          timestamp: Date.now(),
          messageId: this.generateMessageId()
        }
      );
      
      if (published) {
        console.log(`✅ Message published to ${this.config.exchange} with routing key: ${routingKey}`);
        return true;
      } else {
        console.warn('⚠️ Message could not be published (channel buffer full)');
        return false;
      }
    } catch (error) {
      console.error('❌ Error publishing message:', error);
      throw error;
    }
  }

  isConnected() {
    return this.connection !== null && 
           this.channel !== null && 
           !this.connection.connection.stream.destroyed;
  }

  async disconnect() {
    try {
      console.log('🔌 Disconnecting from RabbitMQ...');
      
      if (this.channel) {
        await this.channel.close();
        this.channel = null;
        console.log('✅ RabbitMQ channel closed');
      }
      
      if (this.connection) {
        await this.connection.close();
        this.connection = null;
        console.log('✅ RabbitMQ connection closed');
      }
    } catch (error) {
      console.error('❌ Error during RabbitMQ disconnect:', error);
    }
  }

  generateMessageId() {
    return `msg_${Date.now()}_${Math.random().toString(36).substr(2, 9)}`;
  }

  delay(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
  }

  // Utility method to get queue info
  async getQueueInfo() {
    if (!this.channel) {
      throw new Error('RabbitMQ channel not available');
    }
    
    try {
      const queueInfo = await this.channel.checkQueue(this.config.queue);
      return queueInfo;
    } catch (error) {
      console.error('❌ Error getting queue info:', error);
      throw error;
    }
  }
}

module.exports = RabbitMQService;