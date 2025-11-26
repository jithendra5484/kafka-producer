package com.example.kafka.producer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Slf4j
@Service
@RequiredArgsConstructor
public class KafkaMessageProducer {

    private final KafkaTemplate<String, String> stringKafkaTemplate;
    private final KafkaTemplate<String, Object> jsonKafkaTemplate;

    @Value("${kafka.topics.string-topic}")
    private String stringTopic;

    @Value("${kafka.topics.json-topic}")
    private String jsonTopic;

    /**
     * Send a simple string message to Kafka
     */
    public void sendStringMessage(String message) {
        log.info("Sending string message: {}", message);
        
        CompletableFuture<SendResult<String, String>> future = stringKafkaTemplate.send(stringTopic, message);
        
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("String message sent successfully: [{}] with offset: [{}]", 
                    message, result.getRecordMetadata().offset());
            } else {
                log.error("Failed to send string message: [{}]", message, ex);
            }
        });
    }

    /**
     * Send a string message with a specific key
     */
    public void sendStringMessageWithKey(String key, String message) {
        log.info("Sending string message with key: {} - message: {}", key, message);
        
        CompletableFuture<SendResult<String, String>> future = 
            stringKafkaTemplate.send(stringTopic, key, message);
        
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("String message with key sent successfully: [{}:{}] with offset: [{}]", 
                    key, message, result.getRecordMetadata().offset());
            } else {
                log.error("Failed to send string message with key: [{}:{}]", key, message, ex);
            }
        });
    }

    /**
     * Send a JSON object message to Kafka
     */
    public <T> void sendJsonMessage(T message) {
        log.info("Sending JSON message: {}", message);
        
        CompletableFuture<SendResult<String, Object>> future = 
            jsonKafkaTemplate.send(jsonTopic, message);
        
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("JSON message sent successfully: [{}] with offset: [{}]", 
                    message, result.getRecordMetadata().offset());
            } else {
                log.error("Failed to send JSON message: [{}]", message, ex);
            }
        });
    }

    /**
     * Send a JSON object message with a specific key
     */
    public <T> void sendJsonMessageWithKey(String key, T message) {
        log.info("Sending JSON message with key: {} - message: {}", key, message);
        
        CompletableFuture<SendResult<String, Object>> future = 
            jsonKafkaTemplate.send(jsonTopic, key, message);
        
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("JSON message with key sent successfully: [{}:{}] with offset: [{}]", 
                    key, message, result.getRecordMetadata().offset());
            } else {
                log.error("Failed to send JSON message with key: [{}:{}]", key, message, ex);
            }
        });
    }

    /**
     * Send a JSON message to a custom topic
     */
    public <T> void sendJsonMessageToTopic(String topic, T message) {
        log.info("Sending JSON message to topic {}: {}", topic, message);
        
        CompletableFuture<SendResult<String, Object>> future = 
            jsonKafkaTemplate.send(topic, message);
        
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("JSON message sent to topic {} successfully with offset: [{}]", 
                    topic, result.getRecordMetadata().offset());
            } else {
                log.error("Failed to send JSON message to topic {}: [{}]", topic, message, ex);
            }
        });
    }
}
