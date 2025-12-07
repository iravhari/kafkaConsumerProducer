package com.kafka.producer.service;

import com.kafka.producer.avro.MessageEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

public class KafkaConsumerService {
    private static final Logger logger = LoggerFactory.getLogger(KafkaConsumerService.class);
    
    private final KafkaConsumer<String, MessageEvent> consumer;
    private final String topicName;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private Thread consumerThread;
    
    public KafkaConsumerService(Properties kafkaProperties) {
        // Set consumer group if not already set
        if (!kafkaProperties.containsKey(ConsumerConfig.GROUP_ID_CONFIG)) {
            kafkaProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "kafka-consumer-group-" + System.currentTimeMillis());
        }
        
        // Set auto offset reset if not already set
        if (!kafkaProperties.containsKey(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG)) {
            kafkaProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        }
        
        // Set enable auto commit if not already set
        if (!kafkaProperties.containsKey(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG)) {
            kafkaProperties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        }
        
        // Set key deserializer if not already set
        if (!kafkaProperties.containsKey(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG)) {
            kafkaProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, 
                "org.apache.kafka.common.serialization.StringDeserializer");
        }
        
        // Set value deserializer if not already set (should be Avro deserializer)
        if (!kafkaProperties.containsKey(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG)) {
            kafkaProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, 
                "io.confluent.kafka.serializers.KafkaAvroDeserializer");
        }
        
        this.consumer = new KafkaConsumer<>(kafkaProperties);
        this.topicName = kafkaProperties.getProperty("topic.name", "test-topic");
        logger.info("Kafka Consumer initialized for topic: {} with group: {}", 
            topicName, kafkaProperties.getProperty(ConsumerConfig.GROUP_ID_CONFIG));
    }
    
    public void start() {
        if (running.get()) {
            logger.warn("Consumer is already running");
            return;
        }
        
        running.set(true);
        consumer.subscribe(Collections.singletonList(topicName));
        
        consumerThread = new Thread(() -> {
            logger.info("Starting to consume messages from topic: {}", topicName);
            try {
                while (running.get()) {
                    ConsumerRecords<String, MessageEvent> records = consumer.poll(Duration.ofMillis(100));
                    
                    for (ConsumerRecord<String, MessageEvent> record : records) {
                        handleMessage(record);
                    }
                }
            } catch (Exception e) {
                logger.error("Error while consuming messages", e);
            } finally {
                logger.info("Consumer thread stopped");
            }
        }, "kafka-consumer-thread");
        
        consumerThread.setDaemon(true);
        consumerThread.start();
        logger.info("Consumer started successfully");
    }
    
    public void stop() {
        if (!running.get()) {
            logger.warn("Consumer is not running");
            return;
        }
        
        logger.info("Stopping consumer...");
        running.set(false);
        
        if (consumerThread != null) {
            try {
                consumerThread.join(5000);
            } catch (InterruptedException e) {
                logger.warn("Interrupted while waiting for consumer thread to stop", e);
                Thread.currentThread().interrupt();
            }
        }
        
        consumer.wakeup();
        consumer.close();
        logger.info("Consumer stopped successfully");
    }
    
    private void handleMessage(ConsumerRecord<String, MessageEvent> record) {
        MessageEvent messageEvent = record.value();
        
        logger.info("Received message - Topic: {}, Partition: {}, Offset: {}, Key: {}", 
            record.topic(), record.partition(), record.offset(), record.key());
        logger.info("Message Details - ID: {}, Timestamp: {}, Message: {}, Source: {}", 
            messageEvent.getId(), 
            new java.util.Date(messageEvent.getTimestamp()),
            messageEvent.getMessage(),
            messageEvent.getSource());
        
        if (messageEvent.getMetadata() != null && !messageEvent.getMetadata().isEmpty()) {
            logger.info("Metadata: {}", messageEvent.getMetadata());
        }
        
        // Print to console for user visibility
        System.out.println("\n=== Received Message ===");
        System.out.println("ID: " + messageEvent.getId());
        System.out.println("Timestamp: " + new java.util.Date(messageEvent.getTimestamp()));
        System.out.println("Message: " + messageEvent.getMessage());
        if (messageEvent.getSource() != null) {
            System.out.println("Source: " + messageEvent.getSource());
        }
        if (messageEvent.getMetadata() != null && !messageEvent.getMetadata().isEmpty()) {
            System.out.println("Metadata: " + messageEvent.getMetadata());
        }
        System.out.println("=======================\n");
    }
    
    public boolean isRunning() {
        return running.get();
    }
}

