#!/bin/bash

# Script to run the application in SIT environment

echo "Starting Kafka Producer in SIT environment..."
ENVIRONMENT=sit ./gradlew run

