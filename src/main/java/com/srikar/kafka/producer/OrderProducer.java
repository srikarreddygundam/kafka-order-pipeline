package com.srikar.kafka.producer;

import com.srikar.kafka.model.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

/**
 * OrderProducer publishes OrderEvent messages to Kafka topics.
 *
 * Uses the order ID as the message key to ensure all events
 * for the same order land on the same partition — guaranteeing
 * ordering within a single order's lifecycle.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderProducer {

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Value("${kafka.topics.order-created}")
    private String orderCreatedTopic;

    @Value("${kafka.topics.order-processing}")
    private String orderProcessingTopic;

    @Value("${kafka.topics.order-completed}")
    private String orderCompletedTopic;

    @Value("${kafka.topics.order-failed}")
    private String orderFailedTopic;

    /**
     * Publishes a new order event to the order.created topic.
     */
    public void publishOrderCreated(OrderEvent event) {
        publishEvent(orderCreatedTopic, event);
    }

    /**
     * Publishes an event to the order.processing topic.
     */
    public void publishOrderProcessing(OrderEvent event) {
        publishEvent(orderProcessingTopic, event);
    }

    /**
     * Publishes a completion event to the order.completed topic.
     */
    public void publishOrderCompleted(OrderEvent event) {
        publishEvent(orderCompletedTopic, event);
    }

    /**
     * Publishes a failure event to the order.failed topic.
     */
    public void publishOrderFailed(OrderEvent event) {
        publishEvent(orderFailedTopic, event);
    }

    /**
     * Core publish method — sends message asynchronously and handles
     * success/failure callbacks for observability.
     *
     * Key insight: using orderId as the Kafka key ensures all events
     * for a given order are routed to the same partition, preserving
     * event ordering for that order.
     */
    private void publishEvent(String topic, OrderEvent event) {
        log.info("Publishing event to topic [{}] for orderId: {}, status: {}",
                topic, event.getOrderId(), event.getStatus());

        CompletableFuture<SendResult<String, OrderEvent>> future =
                kafkaTemplate.send(topic, event.getOrderId(), event);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Event published successfully | topic: {} | orderId: {} | partition: {} | offset: {}",
                        topic,
                        event.getOrderId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            } else {
                log.error("Failed to publish event | topic: {} | orderId: {} | error: {}",
                        topic, event.getOrderId(), ex.getMessage(), ex);
            }
        });
    }
}
