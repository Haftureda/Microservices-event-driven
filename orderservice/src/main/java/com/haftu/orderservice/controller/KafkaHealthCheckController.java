package com.haftu.orderservice.controller;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@RequestMapping("/api/orders/kafka-health")
@RestController
public class KafkaHealthCheckController {

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @GetMapping
    public ResponseEntity<Map<String, Object>> checkKafkaHealth() {
        Map<String, Object> health = new HashMap<>();

        try {
            // Test Kafka producer functionality
            String testTopic = "health-check";
            String testKey = "health-test-" + System.currentTimeMillis();
            String testMessage = "Kafka health check at " + LocalDateTime.now();

            // Try to send a message (this tests producer connectivity)
            kafkaTemplate.send(testTopic, testKey, testMessage)
                    .get(5, TimeUnit.SECONDS);

            health.put("status", "UP");
            health.put("message", "Kafka is healthy and responsive");
            health.put("timestamp", LocalDateTime.now().toString());
            health.put("broker", "localhost:9092");
            health.put("testTopic", testTopic);

            return ResponseEntity.ok(health);

        } catch (Exception e) {
            health.put("status", "DOWN");
            health.put("message", "Kafka connection failed: " + e.getMessage());
            health.put("timestamp", LocalDateTime.now().toString());
            health.put("broker", "localhost:9092");
            health.put("error", e.getClass().getSimpleName());

            return ResponseEntity.status(503).body(health);
        }
    }

    @GetMapping("/detailed")
    public ResponseEntity<Map<String, Object>> checkDetailedKafkaHealth() {
        Map<String, Object> detailedHealth = new HashMap<>();
        Map<String, Object> components = new HashMap<>();

        boolean overallHealthy = true;

        // Test 1: Producer connectivity
        Map<String, Object> producerHealth = new HashMap<>();
        try {
            kafkaTemplate.send("health-check", "test-key", "test-value")
                    .get(3, TimeUnit.SECONDS);
            producerHealth.put("status", "UP");
            producerHealth.put("message", "Producer is working");
        } catch (Exception e) {
            producerHealth.put("status", "DOWN");
            producerHealth.put("message", "Producer failed: " + e.getMessage());
            overallHealthy = false;
        }
        components.put("producer", producerHealth);

        // Test 2: Check if required topics exist (you'd need AdminClient for this)
        Map<String, Object> topicsHealth = new HashMap<>();
        try {
            // This is a simplified check - in production, use AdminClient to list topics
            topicsHealth.put("status", "UP");
            topicsHealth.put("message", "Topic check skipped (requires AdminClient)");
            topicsHealth.put("requiredTopics", new String[]{
                    "order-events", "stock-events", "payment-events", "saga-orchestrator"
            });
        } catch (Exception e) {
            topicsHealth.put("status", "DOWN");
            topicsHealth.put("message", "Topic check failed: " + e.getMessage());
            overallHealthy = false;
        }
        components.put("topics", topicsHealth);

        detailedHealth.put("status", overallHealthy ? "UP" : "DOWN");
        detailedHealth.put("timestamp", LocalDateTime.now().toString());
        detailedHealth.put("broker", "localhost:9092");
        detailedHealth.put("components", components);

        return overallHealthy ?
                ResponseEntity.ok(detailedHealth) :
                ResponseEntity.status(503).body(detailedHealth);
    }
}