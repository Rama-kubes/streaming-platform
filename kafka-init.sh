#!/bin/bash

echo "Waiting for brokers to be ready..."
sleep 15

echo "Creating topic: user-events"
kafka-topics --create \
  --bootstrap-server kafka1:29092 \
  --topic user-events \
  --partitions 3 \
  --replication-factor 3 \
  --if-not-exists \
  --config retention.ms=86400000 \
  --config min.insync.replicas=2

echo "Creating topic: order-events"
kafka-topics --create \
  --bootstrap-server kafka1:29092 \
  --topic order-events \
  --partitions 3 \
  --replication-factor 3 \
  --if-not-exists \
  --config retention.ms=86400000 \
  --config min.insync.replicas=2

echo "Creating topic: dead-letter"
kafka-topics --create \
  --bootstrap-server kafka1:29092 \
  --topic dead-letter \
  --partitions 3 \
  --replication-factor 3 \
  --if-not-exists \
  --config retention.ms=604800000

echo "All topics created. Listing:"
kafka-topics --list --bootstrap-server kafka1:29092

echo "Topic details:"
kafka-topics --describe --bootstrap-server kafka1:29092