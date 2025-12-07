package com.kafka.producer.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

public class KafkaConfig {
    private static final Logger logger = LoggerFactory.getLogger(KafkaConfig.class);
    
    public static Properties loadProperties(String environment) throws IOException {
        Properties props = new Properties();
        String configFile = String.format("application-%s.properties", environment);
        
        logger.info("Loading configuration from: {}", configFile);
        
        // Try to load from classpath first
        InputStream inputStream = KafkaConfig.class.getClassLoader()
            .getResourceAsStream(configFile);
        
        if (inputStream == null) {
            throw new IOException("Configuration file not found: " + configFile);
        }
        
        props.load(inputStream);
        inputStream.close();
        
        // Create Kafka producer properties
        Properties kafkaProps = new Properties();
        
        // Basic Kafka properties
        kafkaProps.put("bootstrap.servers", props.getProperty("kafka.bootstrap.servers"));
        kafkaProps.put("acks", props.getProperty("kafka.acks", "all"));
        kafkaProps.put("retries", Integer.parseInt(props.getProperty("kafka.retries", "3")));
        kafkaProps.put("batch.size", Integer.parseInt(props.getProperty("kafka.batch.size", "16384")));
        kafkaProps.put("linger.ms", Integer.parseInt(props.getProperty("kafka.linger.ms", "1")));
        kafkaProps.put("buffer.memory", Long.parseLong(props.getProperty("kafka.buffer.memory", "33554432")));
        
        // Producer serializers
        kafkaProps.put("key.serializer", props.getProperty("kafka.key.serializer"));
        kafkaProps.put("value.serializer", props.getProperty("kafka.value.serializer"));
        
        // Consumer deserializers
        String keyDeserializer = props.getProperty("kafka.key.deserializer");
        if (keyDeserializer != null && !keyDeserializer.isEmpty()) {
            kafkaProps.put("key.deserializer", keyDeserializer);
        }
        String valueDeserializer = props.getProperty("kafka.value.deserializer");
        if (valueDeserializer != null && !valueDeserializer.isEmpty()) {
            kafkaProps.put("value.deserializer", valueDeserializer);
        }
        
        // Consumer configuration
        String consumerGroupId = props.getProperty("kafka.consumer.group.id");
        if (consumerGroupId != null && !consumerGroupId.isEmpty()) {
            kafkaProps.put("group.id", consumerGroupId);
        }
        String autoOffsetReset = props.getProperty("kafka.consumer.auto.offset.reset");
        if (autoOffsetReset != null && !autoOffsetReset.isEmpty()) {
            kafkaProps.put("auto.offset.reset", autoOffsetReset);
        }
        String enableAutoCommit = props.getProperty("kafka.consumer.enable.auto.commit");
        if (enableAutoCommit != null && !enableAutoCommit.isEmpty()) {
            kafkaProps.put("enable.auto.commit", enableAutoCommit);
        }
        
        // Schema Registry configuration (for Confluent Avro serializer/deserializer)
        String schemaRegistryUrl = props.getProperty("kafka.schema.registry.url");
        if (schemaRegistryUrl != null && !schemaRegistryUrl.isEmpty()) {
            kafkaProps.put("schema.registry.url", schemaRegistryUrl);
        }
        
        // Security protocol
        String securityProtocol = props.getProperty("kafka.security.protocol", "PLAINTEXT");
        kafkaProps.put("security.protocol", securityProtocol);
        
        // SSL Configuration (only if enabled)
        boolean sslEnabled = Boolean.parseBoolean(props.getProperty("kafka.ssl.enabled", "false"));
        if (sslEnabled && "SSL".equals(securityProtocol)) {
            configureSSL(kafkaProps, props);
        }
        
        // Topic name (for application use, not Kafka client property)
        String topicName = props.getProperty("kafka.topic.name", "test-topic");
        kafkaProps.put("topic.name", topicName);
        
        logger.info("Kafka configuration loaded successfully. Security Protocol: {}", securityProtocol);
        logger.info("SSL Enabled: {}", sslEnabled);
        logger.info("Topic Name: {}", topicName);
        
        return kafkaProps;
    }
    
    private static void configureSSL(Properties kafkaProps, Properties configProps) {
        logger.info("Configuring SSL properties");
        
        // JKS Keystore/Truststore configuration
        String truststoreLocation = configProps.getProperty("kafka.ssl.truststore.location");
        String truststorePassword = configProps.getProperty("kafka.ssl.truststore.password");
        String keystoreLocation = configProps.getProperty("kafka.ssl.keystore.location");
        String keystorePassword = configProps.getProperty("kafka.ssl.keystore.password");
        String keyPassword = configProps.getProperty("kafka.ssl.key.password");
        
        if (truststoreLocation != null && !truststoreLocation.isEmpty()) {
            kafkaProps.put("ssl.truststore.location", truststoreLocation);
            if (truststorePassword != null) {
                kafkaProps.put("ssl.truststore.password", truststorePassword);
            }
        }
        
        if (keystoreLocation != null && !keystoreLocation.isEmpty()) {
            kafkaProps.put("ssl.keystore.location", keystoreLocation);
            if (keystorePassword != null) {
                kafkaProps.put("ssl.keystore.password", keystorePassword);
            }
            if (keyPassword != null) {
                kafkaProps.put("ssl.key.password", keyPassword);
            }
        }
        
        // PEM Certificate configuration (alternative to JKS)
        String certLocation = configProps.getProperty("kafka.ssl.certificate.location");
        String keyLocation = configProps.getProperty("kafka.ssl.key.location");
        String caLocation = configProps.getProperty("kafka.ssl.ca.location");
        
        if (certLocation != null && !certLocation.isEmpty()) {
            kafkaProps.put("ssl.certificate.location", certLocation);
        }
        if (keyLocation != null && !keyLocation.isEmpty()) {
            kafkaProps.put("ssl.key.location", keyLocation);
        }
        if (caLocation != null && !caLocation.isEmpty()) {
            kafkaProps.put("ssl.ca.location", caLocation);
        }
        
        // Endpoint identification
        String endpointAlgorithm = configProps.getProperty("kafka.ssl.endpoint.identification.algorithm", "");
        if (!endpointAlgorithm.isEmpty()) {
            kafkaProps.put("ssl.endpoint.identification.algorithm", endpointAlgorithm);
        } else {
            kafkaProps.put("ssl.endpoint.identification.algorithm", "");
        }
        
        logger.info("SSL configuration completed");
    }
}

