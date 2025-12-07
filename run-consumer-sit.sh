#!/bin/bash

# Script to run the consumer in SIT environment

echo "Starting Kafka Consumer in SIT environment..."
ENVIRONMENT=sit MODE=consumer ./gradlew run

