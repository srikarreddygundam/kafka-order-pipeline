package com.srikar.kafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Kafka topic configuration.
 * Creates all topics on application startup if they don't exist.
 *
 * Topics:
 *  - order.created     : New orders enter the pipeline
 *  - order.processing  : Orders being actively processed
 *  - order.completed   : Successfully fulfilled orders
 *  - order.failed      : Failed orders for alerting/retry
 */
@Configuration
public class KafkaTopicConfig {

    @Value("${kafka.topics.order-created}")
    private String orderCreatedTopic;

    @Value("${kafka.topics.order-processing}")
    private String orderProcessingTopic;

    @Value("${kafka.topics.order-completed}")
    private String orderCompletedTopic;

    @Value("${kafka.topics.order-failed}")
    private String orderFailedTopic;

    @Bean
    public NewTopic orderCreatedTopic() {
        return TopicBuilder.name(orderCreatedTopic)
                .partitions(3)   // 3 partitions for parallel processing
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic orderProcessingTopic() {
        return TopicBuilder.name(orderProcessingTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic orderCompletedTopic() {
        return TopicBuilder.name(orderCompletedTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic orderFailedTopic() {
        return TopicBuilder.name(orderFailedTopic)
                .partitions(1)
                .replicas(1)
                .build();
    }
}
