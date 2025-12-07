#!/bin/bash

# Script to run the consumer in local environment

echo "Starting Kafka Consumer in LOCAL environment..."
ENVIRONMENT=local MODE=consumer ./gradlew run

