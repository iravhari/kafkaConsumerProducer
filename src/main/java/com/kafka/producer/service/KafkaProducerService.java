package com.kafka.producer.service;

import com.kafka.producer.avro.MessageEvent;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

public class KafkaProducerService {
    private static final Logger logger = LoggerFactory.getLogger(KafkaProducerService.class);
    
    private final KafkaProducer<String, MessageEvent> producer;
    private final String topicName;
    
    public KafkaProducerService(Properties kafkaProperties) {
        this.producer = new KafkaProducer<>(kafkaProperties);
        // Default topic name, can be overridden via properties
        this.topicName = kafkaProperties.getProperty("topic.name", "test-topic");
        logger.info("Kafka Producer initialized for topic: {} with Avro serialization", topicName);
    }
    
    public void sendMessage(String message) {
        sendMessage(null, message, null, null);
    }
    
    public void sendMessage(String key, String message) {
        sendMessage(key, message, null, null);
    }
    
    public void sendMessage(String key, String message, String source, Map<String, String> metadata) {
        try {
            // Create Avro message event
            MessageEvent messageEvent = MessageEvent.newBuilder()
                .setId(UUID.randomUUID().toString())
                .setTimestamp(Instant.now().toEpochMilli())
                .setMessage(message)
                .setSource(source)
                .setMetadata(metadata != null ? metadata : new HashMap<>())
                .build();
            
            ProducerRecord<String, MessageEvent> record = new ProducerRecord<>(topicName, key, messageEvent);
            
            producer.send(record, (recordMetadata, exception) -> {
                if (exception != null) {
                    logger.error("Error sending message to Kafka", exception);
                } else {
                    logger.info("Avro message sent successfully - Topic: {}, Partition: {}, Offset: {}, MessageId: {}", 
                        recordMetadata.topic(), recordMetadata.partition(), recordMetadata.offset(), messageEvent.getId());
                }
            });
            
        } catch (Exception e) {
            logger.error("Exception while sending Avro message to Kafka", e);
        }
    }
    
    public void close() {
        if (producer != null) {
            producer.flush();
            producer.close();
            logger.info("Kafka Producer closed");
        }
    }
}

