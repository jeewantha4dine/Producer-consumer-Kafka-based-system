import { Kafka, type EachMessagePayload } from 'kafkajs';
import avro from 'avsc';
import * as fs from 'fs';
import * as path from 'path';

// Load Avro schema
const schemaPath = path.join(__dirname, '../schemas/order.avsc');
const orderSchema = avro.Type.forSchema(JSON.parse(fs.readFileSync(schemaPath, 'utf-8')));

// Initialize Kafka
const kafka = new Kafka({
  clientId: 'order-consumer',
  brokers: ['localhost:9092'],
});

const consumer = kafka.consumer({ groupId: 'order-processing-group' });
const producer = kafka.producer(); // For DLQ

interface Order {
  orderId: string;
  product: string;
  price: number;
}

// State for running average
let totalPrice = 0;
let orderCount = 0;

// Retry configuration
const MAX_RETRIES = 3;
const retryMap = new Map<string, number>();

async function processMessage(payload: EachMessagePayload) {
  const { message, partition, topic } = payload;

  try {
    // Deserialize Avro message
    const order = orderSchema.fromBuffer(message.value as Buffer) as Order;
    console.log(`\n📦 Processing Order: ${JSON.stringify(order)}`);

    // Simulate random failures (10% chance)
    if (Math.random() < 0.1) {
      throw new Error('Temporary processing error');
    }

    // Update running average
    totalPrice += order.price;
    orderCount++;
    const runningAverage = totalPrice / orderCount;

    console.log(`💰 Running Average Price: $${runningAverage.toFixed(2)}`);
    console.log(`📊 Total Orders Processed: ${orderCount}`);

    // Clear retry count on success
    if (retryMap.has(order.orderId)) {
      retryMap.delete(order.orderId);
    }

  } catch (error) {
    await handleError(message, error as Error);
  }
}

async function handleError(message: any, error: Error) {
  const order = orderSchema.fromBuffer(message.value as Buffer) as Order;
  const retryCount = retryMap.get(order.orderId) || 0;

  console.error(`❌ Error processing ${order.orderId}: ${error.message}`);

  if (retryCount < MAX_RETRIES) {
    // Retry logic
    retryMap.set(order.orderId, retryCount + 1);
    console.log(`🔄 Retry attempt ${retryCount + 1}/${MAX_RETRIES} for ${order.orderId}`);
    
    // In a real system, you might re-queue this
    // For this demo, we'll just log it
  } else {
    // Send to Dead Letter Queue
    console.log(`💀 Sending ${order.orderId} to DLQ after ${MAX_RETRIES} failures`);
    
    await producer.send({
      topic: 'orders-dlq',
      messages: [
        {
          key: order.orderId,
          value: message.value,
          headers: {
            'error-message': error.message,
            'original-topic': 'orders',
            'retry-count': retryCount.toString(),
          },
        },
      ],
    });

    retryMap.delete(order.orderId);
  }
}

async function startConsumer() {
  await producer.connect();
  await consumer.connect();
  console.log('Consumer connected to Kafka');

  // Subscribe to the orders topic
  await consumer.subscribe({ topic: 'orders', fromBeginning: true });

  // Process messages
  await consumer.run({
    eachMessage: processMessage,
  });
}

// Graceful shutdown
process.on('SIGINT', async () => {
  console.log('\nShutting down consumer...');
  await consumer.disconnect();
  await producer.disconnect();
  process.exit(0);
});

startConsumer().catch(console.error);