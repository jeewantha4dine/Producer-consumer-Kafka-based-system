#!/bin/bash

echo "Starting Kafka Order Processing System..."

# Start Kafka
echo "Starting Kafka..."
docker-compose up -d

# Wait for Kafka to be ready
echo "Waiting for Kafka to be ready (15 seconds)..."
sleep 15

# Create topics
echo "Creating topics..."
docker exec -it $(docker ps -q -f name=kafka) kafka-topics --create --topic orders --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 2>/dev/null || echo "orders topic exists"

docker exec -it $(docker ps -q -f name=kafka) kafka-topics --create --topic orders-dlq --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 2>/dev/null || echo "orders-dlq topic exists"

echo "System ready!"
echo "Now run:"
echo "  Terminal 1: npm run consumer"
echo "  Terminal 2: npm run producer"