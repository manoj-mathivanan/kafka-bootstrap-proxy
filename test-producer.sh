#!/bin/bash

# Simple test script to run producer through proxy

echo "Starting Kafka Producer Test..."
echo "Connecting to: localhost:9092"
echo "Topic: test-topic"
echo ""

cd /Users/mmathivanan/git/kafka-bootstrap-service

# Run with Maven exec plugin
mvn exec:java -Dexec.mainClass="com.kafka.bootstrap.producer.SimpleKafkaProducer" -Dexec.args="localhost:9092 test-topic" -Dexec.cleanupDaemonThreads=false
