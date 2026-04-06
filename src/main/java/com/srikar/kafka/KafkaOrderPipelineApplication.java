package com.srikar.kafka;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.scheduling.annotation.EnableAsync;

/**
 * Kafka Order Processing Pipeline
 *
 * Demonstrates event-driven architecture using Apache Kafka and Spring Boot.
 * Orders flow through multiple processing stages via Kafka topics:
 *
 *   [REST API] → order.created → [Processor] → order.processing
 *             → [Fulfillment]  → order.completed / order.failed
 *
 * Author: Srikar Reddy Gundam
 * GitHub: https://github.com/srikarreddygundam
 */
@SpringBootApplication
@EnableKafka
@EnableAsync
public class KafkaOrderPipelineApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaOrderPipelineApplication.class, args);
    }
}
