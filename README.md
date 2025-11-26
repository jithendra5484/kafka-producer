# Kafka Producer Service

A Spring Boot application demonstrating Kafka producer implementation with minimal configuration using Spring Boot 3.x and modern Java features.

## Features

- **Zero Manual Configuration**: Uses Spring Boot auto-configuration for Kafka
- **Lombok Integration**: Eliminates boilerplate code
- **KafkaTemplate**: Pre-configured for both String and JSON messages
- **Type-Safe POJOs**: User and Order models with Lombok annotations
- **REST API**: Easy-to-use endpoints for testing
- **Async Processing**: Non-blocking message sending with callbacks
- **Topic Auto-Creation**: Automatic topic creation on startup

## Prerequisites

- Java 17+
- Maven 3.6+
- Apache Kafka 2.8+ (running on localhost:9092)

## Project Structure

```
kafka-producer/
├── src/main/java/com/example/kafka/
│   ├── KafkaProducerApplication.java
│   ├── config/
│   │   └── KafkaTopicConfig.java
│   ├── controller/
│   │   └── KafkaProducerController.java
│   ├── model/
│   │   ├── User.java
│   │   └── Order.java
│   └── producer/
│       └── KafkaMessageProducer.java
├── src/main/resources/
│   └── application.yml
├── pom.xml
└── README.md
```

## Configuration

All Kafka configuration is in `application.yml`:

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
```

## Running the Application

1. Start Kafka and Zookeeper:
```bash
# Start Zookeeper
bin/zookeeper-server-start.sh config/zookeeper.properties

# Start Kafka
bin/kafka-server-start.sh config/server.properties
```

2. Build and run the application:
```bash
mvn clean install
mvn spring-boot:run
```

## API Endpoints

### Send String Message
```bash
curl -X POST "http://localhost:8080/api/kafka/string?message=Hello%20Kafka"
```

### Send String Message with Key
```bash
curl -X POST "http://localhost:8080/api/kafka/string/key?key=user1&message=Hello%20User1"
```

### Send User JSON Message
```bash
curl -X POST http://localhost:8080/api/kafka/user \
  -H "Content-Type: application/json" \
  -d '{
    "id": 1,
    "name": "John Doe",
    "email": "john@example.com",
    "department": "Engineering"
  }'
```

### Send Order JSON Message
```bash
curl -X POST http://localhost:8080/api/kafka/order \
  -H "Content-Type: application/json" \
  -d '{
    "orderId": "ORD-001",
    "customerId": "CUST-123",
    "amount": 99.99,
    "status": "PENDING",
    "orderDate": "2024-01-15T10:30:00"
  }'
```

### Send Message to Custom Topic
```bash
curl -X POST http://localhost:8080/api/kafka/custom/my-custom-topic \
  -H "Content-Type: application/json" \
  -d '{"key": "value"}'
```

## Key Components

### KafkaMessageProducer
- Uses `KafkaTemplate<String, String>` for string messages
- Uses `KafkaTemplate<String, Object>` for JSON messages
- Provides async callbacks for success/failure handling
- Supports both keyed and non-keyed messages

### Models
- **User**: Sample POJO with Lombok annotations
- **Order**: Sample POJO demonstrating complex types

### Configuration
- **KafkaTopicConfig**: Auto-creates topics on startup
- **application.yml**: Centralized Kafka configuration

## Dependencies

- Spring Boot 3.2.0
- Spring Kafka
- Lombok
- Jackson (JSON serialization)

## Benefits

✅ No manual Kafka producer configuration
✅ No boilerplate getters/setters (Lombok)
✅ Type-safe message sending
✅ Automatic JSON serialization
✅ Async processing with callbacks
✅ Easy to extend and maintain
