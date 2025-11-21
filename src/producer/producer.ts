import { Kafka } from 'kafkajs';
import avro from 'avsc';
import * as fs from 'fs';
import * as path from 'path';

// Load Avro schema
const schemaPath = path.join(__dirname, '../schemas/order.avsc');
const orderSchema = avro.Type.forSchema(JSON.parse(fs.readFileSync(schemaPath, 'utf-8')));

// Initialize Kafka
const kafka = new Kafka({
  clientId: 'order-producer',
  brokers: ['localhost:9092'],
});

const producer = kafka.producer();

interface Order {
  orderId: string;
  product: string;
  price: number;
}

async function produceOrders() {
  await producer.connect();
  console.log('Producer connected to Kafka');

  const products = ['Laptop', 'Phone', 'Tablet', 'Headphones', 'Mouse'];
  
  // Produce 20 orders
  for (let i = 1; i <= 20; i++) {
    const order: Order = {
      orderId: `ORDER-${1000 + i}`,
      product: products[Math.floor(Math.random() * products.length)],
      price: parseFloat((Math.random() * 1000 + 10).toFixed(2)),
    };

    // Serialize with Avro
    const encodedMessage = orderSchema.toBuffer(order);

    await producer.send({
      topic: 'orders',
      messages: [
        {
          key: order.orderId,
          value: encodedMessage,
        },
      ],
    });

    console.log(`Produced: ${JSON.stringify(order)}`);
    
    // Wait 1 second between messages
    await new Promise(resolve => setTimeout(resolve, 1000));
  }

  await producer.disconnect();
  console.log('Producer disconnected');
}

produceOrders().catch(console.error);