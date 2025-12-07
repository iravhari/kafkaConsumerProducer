# Kafka Producer/Consumer - Java Project

A Java-based Kafka Producer and Consumer application with Gradle build system, Docker Compose setup, and environment-specific configurations.

## Features

- **Gradle Build System**: Java 17 project with Gradle
- **Docker Compose**: Kafka, Zookeeper, Schema Registry, and Kafka UI setup
- **Avro Serialization**: Messages are serialized/deserialized using Avro format with schema registry
- **Environment Configuration**: Separate configurations for Local (no SSL) and SIT (with SSL/PEM)
- **Kafka Producer Service**: Ready-to-use Kafka producer implementation with Avro support
- **Kafka Consumer Service**: Ready-to-use Kafka consumer implementation with Avro support
- **Multiple Modes**: Run as producer only, consumer only, or both simultaneously

## Prerequisites

- Java 17 or higher
- Docker and Docker Compose
- Gradle (optional, wrapper will be generated)

## Project Structure

```
kafkaProducer/
├── src/
│   ├── main/
│   │   ├── java/
│   │   │   └── com/kafka/producer/
│   │   │       ├── KafkaProducerApplication.java
│   │   │       ├── config/
│   │   │       │   └── KafkaConfig.java
│   │   │       └── service/
│   │   │           ├── KafkaProducerService.java
│   │   │           └── KafkaConsumerService.java
│   │   └── resources/
│   │       ├── application.properties
│   │       ├── application-local.properties
│   │       └── application-sit.properties
├── build.gradle
├── settings.gradle
├── docker-compose.yaml (for local environment)
├── docker-compose.sit.yaml (for SIT environment)
└── README.md
```

## Setup

### 1. Initialize Gradle Wrapper

If you don't have Gradle installed, you can generate the wrapper:

```bash
# If you have Gradle installed
gradle wrapper

# Or download Gradle wrapper manually from:
# https://raw.githubusercontent.com/gradle/gradle/master/gradle/wrapper/gradle-wrapper.jar
# Place it in gradle/wrapper/gradle-wrapper.jar
```

### 2. Build the Project

**Important**: The build process will generate Avro Java classes from the schema files.

```bash
./gradlew build
```

This will:
- Generate Java classes from Avro schema (`MessageEvent.avsc`)
- Compile all Java source files including generated Avro classes
- Create the application JAR file

### 3. Run Docker Compose

#### Local Environment (No SSL)

```bash
docker-compose up -d
```

This will start:
- Zookeeper on port 2181
- Kafka on port 9092
- Schema Registry on port 8081
- Kafka UI on port 8080

Access:
- Kafka UI: http://localhost:8080
- Schema Registry: http://localhost:8081

#### SIT Environment (With SSL)

For SIT environment, you need to set up SSL certificates first:

1. Create certificate directories:
```bash
mkdir -p certs/kafka certs/zookeeper certs/kafka-ui
```

2. Place your SSL certificates in the appropriate directories:
   - `certs/kafka/`: Kafka server keystore and truststore (JKS format)
   - `certs/kafka-ui/`: Kafka UI client keystore and truststore (JKS format)
   - `src/main/resources/certs/`: Client certificates for the Java application

3. Set environment variables (optional, defaults to "changeit"):
```bash
export KAFKA_SSL_KEYSTORE_PASSWORD=your_password
export KAFKA_SSL_KEY_PASSWORD=your_password
export KAFKA_SSL_TRUSTSTORE_PASSWORD=your_password
```

4. Start SIT environment:
```bash
docker-compose -f docker-compose.sit.yaml up -d
```

## Running the Application

The application supports three modes:
- **producer**: Send messages to Kafka (default)
- **consumer**: Consume messages from Kafka
- **both**: Run producer and consumer simultaneously

### Local Environment

#### Producer Mode (Default)
```bash
# Using helper script
./run-local.sh

# Or manually
ENVIRONMENT=local MODE=producer ./gradlew run
```

#### Consumer Mode
```bash
# Using helper script
./run-consumer-local.sh

# Or manually
ENVIRONMENT=local MODE=consumer ./gradlew run
```

#### Both Producer and Consumer
```bash
# Using helper script
./run-both-local.sh

# Or manually
ENVIRONMENT=local MODE=both ./gradlew run
```

### SIT Environment

#### Producer Mode
```bash
ENVIRONMENT=sit MODE=producer ./gradlew run
```

#### Consumer Mode
```bash
# Using helper script
./run-consumer-sit.sh

# Or manually
ENVIRONMENT=sit MODE=consumer ./gradlew run
```

### Using System Properties

You can also use system properties instead of environment variables:

```bash
# Producer
./gradlew run -Denvironment=local -Dmode=producer

# Consumer
./gradlew run -Denvironment=local -Dmode=consumer

# Both
./gradlew run -Denvironment=local -Dmode=both
```

### Interactive Modes

- **Producer Mode**: Type messages to send to Kafka. Type 'exit' to quit.
- **Consumer Mode**: Automatically consumes messages from Kafka. Press Ctrl+C to stop.
- **Both Mode**: Type messages to send, while simultaneously consuming messages in the background.

## Configuration

### Local Environment (`application-local.properties`)

- **Bootstrap Servers**: `localhost:9092`
- **Security Protocol**: `PLAINTEXT`
- **SSL**: Disabled
- **Value Serializer**: `KafkaAvroSerializer` (Avro format)
- **Schema Registry**: `http://localhost:8081`

### SIT Environment (`application-sit.properties`)

- **Bootstrap Servers**: `localhost:9094`
- **Security Protocol**: `SSL`
- **SSL**: Enabled with JKS keystore/truststore and PEM certificate support
- **Value Serializer**: `KafkaAvroSerializer` (Avro format)
- **Schema Registry**: Configurable via `SCHEMA_REGISTRY_URL` environment variable

### Avro Schema

The project uses an Avro schema defined in `src/main/avro/MessageEvent.avsc`:

- **id**: Unique message identifier (string)
- **timestamp**: Message timestamp in milliseconds (long)
- **message**: The message content (string)
- **source**: Optional source of the message (string, nullable)
- **metadata**: Additional metadata as key-value pairs (map<string, string>)

The schema is automatically compiled to Java classes during the build process.

### SSL Certificate Configuration

The SIT environment supports both JKS and PEM certificate formats:

**JKS Format:**
- `kafka.ssl.truststore.location`: Path to truststore JKS file
- `kafka.ssl.truststore.password`: Truststore password
- `kafka.ssl.keystore.location`: Path to keystore JKS file
- `kafka.ssl.keystore.password`: Keystore password
- `kafka.ssl.key.password`: Key password

**PEM Format:**
- `kafka.ssl.certificate.location`: Path to client certificate (PEM)
- `kafka.ssl.key.location`: Path to client private key (PEM)
- `kafka.ssl.ca.location`: Path to CA certificate (PEM)

## Docker Compose Commands

### Start Services
```bash
# Local
docker-compose up -d

# SIT
docker-compose -f docker-compose.sit.yaml up -d
```

### Stop Services
```bash
# Local
docker-compose down

# SIT
docker-compose -f docker-compose.sit.yaml down
```

### View Logs
```bash
# Local
docker-compose logs -f

# SIT
docker-compose -f docker-compose.sit.yaml logs -f
```

## Development

### Build
```bash
./gradlew build
```

### Run Tests
```bash
./gradlew test
```

### Clean Build
```bash
./gradlew clean build
```

## Troubleshooting

### Port Already in Use

If ports 2181, 9092, or 8080 are already in use, modify the port mappings in `docker-compose.yaml`.

### SSL Certificate Issues

1. Ensure certificates are in the correct format (JKS or PEM)
2. Verify certificate paths in configuration files
3. Check certificate passwords match environment variables
4. Ensure certificates are readable by the application

### Kafka Connection Issues

1. Verify Docker containers are running: `docker ps`
2. Check Kafka logs: `docker-compose logs kafka`
3. Verify bootstrap servers configuration matches Docker setup
4. For SIT, ensure SSL certificates are properly configured

## License

This project is provided as-is for development purposes.

