package com.example.kafka.controller;

import com.example.kafka.model.Student;
import com.example.kafka.producer.KafkaMessageProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/kafka")
@RequiredArgsConstructor
public class KafkaProducerController {

    private final KafkaMessageProducer kafkaMessageProducer;

    @PostMapping("/string")
    public ResponseEntity<String> sendStringMessage() {
        kafkaMessageProducer.sendStringMessage("messsssssssssssage");
        return ResponseEntity.ok("String message sent successfully");
    }

    @PostMapping("/string/key")
    public ResponseEntity<String> sendStringMessageWithKey(
            @RequestParam String key, 
            @RequestParam String message) {
        kafkaMessageProducer.sendStringMessageWithKey(key, message);
        return ResponseEntity.ok("String message with key sent successfully");
    }

    @PostMapping("/student")
    public ResponseEntity<String> sendStudentMessage(@RequestBody Student student) {
        kafkaMessageProducer.sendJsonMessage(student);
        return ResponseEntity.ok("Student message sent successfully");
    }

    @PostMapping("/student/key")
    public ResponseEntity<String> sendStudentMessageWithKey(
            @RequestParam String key, 
            @RequestBody Student student) {
        kafkaMessageProducer.sendJsonMessageWithKey(key, student);
        return ResponseEntity.ok("Student message with key sent successfully");
    }

    @PostMapping("/custom/{topic}")
    public ResponseEntity<String> sendMessageToCustomTopic(
            @PathVariable String topic, 
            @RequestBody Object message) {
        kafkaMessageProducer.sendJsonMessageToTopic(topic, message);
        return ResponseEntity.ok("Message sent to topic: " + topic);
    }
}
