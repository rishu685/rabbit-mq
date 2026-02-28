/**
 * Test Message Publisher for RabbitMQ + Socket.IO Worker
 * 
 * This script sends test messages to RabbitMQ to demonstrate 
 * the real-time message processing capabilities.
 * 
 * Usage:
 *   node test-publisher.js
 *   node test-publisher.js --count 10
 *   node test-publisher.js --interval 2000
 */

require('dotenv').config();
const amqp = require('amqplib');

class TestPublisher {
  constructor() {
    this.config = {
      url: process.env.RABBITMQ_URL || 'amqp://localhost:5672',
      exchange: process.env.RABBITMQ_EXCHANGE || 'notifications',
      routingKeys: [
        'update.user.login',
        'update.user.logout',
        'update.order.created',
        'update.order.completed',
        'update.notification.sent',
        'update.system.alert',
        'update.chat.message'
      ]
    };
  }

  async connect() {
    try {
      console.log('🔗 Connecting to RabbitMQ...');
      this.connection = await amqp.connect(this.config.url);
      this.channel = await this.connection.createChannel();
      
      // Ensure exchange exists
      await this.channel.assertExchange(this.config.exchange, 'topic', {
        durable: true
      });
      
      console.log('✅ Connected to RabbitMQ and exchange ready');
      return true;
    } catch (error) {
      console.error('❌ Failed to connect to RabbitMQ:', error.message);
      return false;
    }
  }

  generateTestMessage(index) {
    const routingKey = this.config.routingKeys[
      Math.floor(Math.random() * this.config.routingKeys.length)
    ];
    
    const messageTypes = {
      'update.user.login': {
        type: 'USER_LOGIN',
        userId: `user_${Math.floor(Math.random() * 1000)}`,
        timestamp: new Date().toISOString(),
        ip: `192.168.1.${Math.floor(Math.random() * 255)}`,
        userAgent: 'Mozilla/5.0 (Test Browser)'
      },
      'update.user.logout': {
        type: 'USER_LOGOUT',
        userId: `user_${Math.floor(Math.random() * 1000)}`,
        sessionDuration: Math.floor(Math.random() * 3600),
        timestamp: new Date().toISOString()
      },
      'update.order.created': {
        type: 'ORDER_CREATED',
        orderId: `order_${Date.now()}_${Math.floor(Math.random() * 1000)}`,
        customerId: `customer_${Math.floor(Math.random() * 500)}`,
        amount: (Math.random() * 500 + 10).toFixed(2),
        currency: 'USD',
        items: Math.floor(Math.random() * 5) + 1,
        timestamp: new Date().toISOString()
      },
      'update.order.completed': {
        type: 'ORDER_COMPLETED',
        orderId: `order_${Date.now()}_${Math.floor(Math.random() * 1000)}`,
        status: 'completed',
        deliveryMethod: Math.random() > 0.5 ? 'pickup' : 'delivery',
        timestamp: new Date().toISOString()
      },
      'update.notification.sent': {
        type: 'NOTIFICATION_SENT',
        notificationId: `notif_${Date.now()}`,
        recipientId: `user_${Math.floor(Math.random() * 1000)}`,
        channel: Math.random() > 0.5 ? 'email' : 'sms',
        subject: 'Test notification message',
        timestamp: new Date().toISOString()
      },
      'update.system.alert': {
        type: 'SYSTEM_ALERT',
        severity: ['low', 'medium', 'high', 'critical'][Math.floor(Math.random() * 4)],
        service: ['api-server', 'database', 'cache', 'queue'][Math.floor(Math.random() * 4)],
        message: 'System performance alert detected',
        metrics: {
          cpuUsage: Math.floor(Math.random() * 100),
          memoryUsage: Math.floor(Math.random() * 100),
          diskUsage: Math.floor(Math.random() * 100)
        },
        timestamp: new Date().toISOString()
      },
      'update.chat.message': {
        type: 'CHAT_MESSAGE',
        messageId: `msg_${Date.now()}_${Math.floor(Math.random() * 1000)}`,
        fromUserId: `user_${Math.floor(Math.random() * 100)}`,
        toUserId: `user_${Math.floor(Math.random() * 100)}`,
        content: `Test message #${index + 1} - Hello from RabbitMQ!`,
        timestamp: new Date().toISOString()
      }
    };

    const baseMessage = messageTypes[routingKey] || {
      type: 'GENERIC_UPDATE',
      data: `Test message #${index + 1}`,
      timestamp: new Date().toISOString()
    };

    return {
      routingKey,
      message: {
        id: `msg_${Date.now()}_${Math.floor(Math.random() * 10000)}`,
        ...baseMessage,
        sequence: index + 1
      }
    };
  }

  async publishMessage(routingKey, message) {
    try {
      const messageBuffer = Buffer.from(JSON.stringify(message));
      const success = this.channel.publish(
        this.config.exchange,
        routingKey,
        messageBuffer,
        {
          persistent: true,
          timestamp: Date.now(),
          messageId: message.id
        }
      );

      if (success) {
        console.log(`📤 Published message to ${routingKey}:`, {
          id: message.id,
          type: message.type,
          sequence: message.sequence
        });
        return true;
      } else {
        console.warn('⚠️ Failed to publish message (buffer full)');
        return false;
      }
    } catch (error) {
      console.error('❌ Error publishing message:', error);
      return false;
    }
  }

  async publishTestMessages(count = 5, interval = 1000) {
    console.log(`🚀 Publishing ${count} test messages with ${interval}ms interval...`);
    
    for (let i = 0; i < count; i++) {
      const { routingKey, message } = this.generateTestMessage(i);
      await this.publishMessage(routingKey, message);
      
      if (i < count - 1) {
        await this.delay(interval);
      }
    }
    
    console.log(`✅ Finished publishing ${count} test messages`);
  }

  async publishBurst(count = 10) {
    console.log(`💥 Publishing ${count} messages in rapid succession...`);
    
    const promises = [];
    for (let i = 0; i < count; i++) {
      const { routingKey, message } = this.generateTestMessage(i);
      promises.push(this.publishMessage(routingKey, message));
    }
    
    const results = await Promise.all(promises);
    const successful = results.filter(r => r).length;
    console.log(`✅ Burst complete: ${successful}/${count} messages published successfully`);
  }

  delay(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
  }

  async disconnect() {
    try {
      if (this.channel) {
        await this.channel.close();
      }
      if (this.connection) {
        await this.connection.close();
      }
      console.log('✅ Disconnected from RabbitMQ');
    } catch (error) {
      console.error('❌ Error disconnecting:', error);
    }
  }
}

// CLI Interface
async function main() {
  const args = process.argv.slice(2);
  const countArg = args.find(arg => arg.startsWith('--count='));
  const intervalArg = args.find(arg => arg.startsWith('--interval='));
  const burstFlag = args.includes('--burst');
  
  const count = countArg ? parseInt(countArg.split('=')[1]) : 5;
  const interval = intervalArg ? parseInt(intervalArg.split('=')[1]) : 1000;

  const publisher = new TestPublisher();
  
  try {
    const connected = await publisher.connect();
    if (!connected) {
      console.error('❌ Could not connect to RabbitMQ. Make sure it\'s running!');
      process.exit(1);
    }

    if (burstFlag) {
      await publisher.publishBurst(count);
    } else {
      await publisher.publishTestMessages(count, interval);
    }

  } catch (error) {
    console.error('❌ Error:', error);
  } finally {
    await publisher.disconnect();
  }
}

// Handle Ctrl+C gracefully
process.on('SIGINT', async () => {
  console.log('\n🛑 Received SIGINT, shutting down gracefully...');
  process.exit(0);
});

if (require.main === module) {
  main().catch(console.error);
}

module.exports = TestPublisher;