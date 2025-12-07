package com.kafka.producer;

import com.kafka.producer.config.KafkaConfig;
import com.kafka.producer.service.KafkaConsumerService;
import com.kafka.producer.service.KafkaProducerService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.Scanner;

public class KafkaProducerApplication {
    private static final Logger logger = LoggerFactory.getLogger(KafkaProducerApplication.class);

    public static void main(String[] args) {
        logger.info("Starting Kafka Producer/Consumer Application");
        
        // Determine environment from system property or environment variable
        String environment = System.getProperty("environment", 
            System.getenv().getOrDefault("ENVIRONMENT", "local"));
        logger.info("Running in environment: {}", environment);
        
        // Determine mode: producer, consumer, or both
        String mode = System.getProperty("mode", 
            System.getenv().getOrDefault("MODE", "producer"));
        logger.info("Running in mode: {}", mode);
        
        try {
            // Load configuration based on environment
            Properties kafkaProperties = KafkaConfig.loadProperties(environment);
            
            KafkaProducerService producerService = null;
            KafkaConsumerService consumerService = null;
            
            // Initialize services based on mode
            if ("producer".equalsIgnoreCase(mode) || "both".equalsIgnoreCase(mode)) {
                producerService = new KafkaProducerService(kafkaProperties);
                logger.info("Kafka Producer initialized");
            }
            
            if ("consumer".equalsIgnoreCase(mode) || "both".equalsIgnoreCase(mode)) {
                consumerService = new KafkaConsumerService(kafkaProperties);
                consumerService.start();
                logger.info("Kafka Consumer initialized and started");
            }
            
            // Interactive mode for producer
            if (producerService != null && !"consumer".equalsIgnoreCase(mode)) {
                logger.info("Kafka Producer is ready. Type messages to send (type 'exit' to quit):");
                Scanner scanner = new Scanner(System.in);
                
                while (true) {
                    System.out.print("Enter message: ");
                    String message = scanner.nextLine();
                    
                    if ("exit".equalsIgnoreCase(message)) {
                        break;
                    }
                    
                    if (!message.trim().isEmpty()) {
                        producerService.sendMessage(message);
                    }
                }
                
                scanner.close();
            } else if (consumerService != null && !"producer".equalsIgnoreCase(mode)) {
                // Consumer-only mode - keep running until interrupted
                logger.info("Kafka Consumer is running. Press Ctrl+C to stop...");
                try {
                    while (consumerService.isRunning()) {
                        Thread.sleep(1000);
                    }
                } catch (InterruptedException e) {
                    logger.info("Interrupted, shutting down...");
                }
            } else if ("both".equalsIgnoreCase(mode)) {
                // Both producer and consumer mode
                logger.info("Kafka Producer and Consumer are ready.");
                logger.info("Type messages to send (type 'exit' to quit):");
                Scanner scanner = new Scanner(System.in);
                
                while (true) {
                    System.out.print("Enter message (or 'exit' to quit): ");
                    String message = scanner.nextLine();
                    
                    if ("exit".equalsIgnoreCase(message)) {
                        break;
                    }
                    
                    if (!message.trim().isEmpty() && producerService != null) {
                        producerService.sendMessage(message);
                    }
                }
                
                scanner.close();
            }
            
            // Cleanup
            if (producerService != null) {
                producerService.close();
            }
            if (consumerService != null) {
                consumerService.stop();
            }
            
            logger.info("Kafka Application stopped");
            
        } catch (Exception e) {
            logger.error("Error starting Kafka Application", e);
            System.exit(1);
        }
    }
}

