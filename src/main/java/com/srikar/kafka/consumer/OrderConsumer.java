package com.srikar.kafka.consumer;

import com.srikar.kafka.model.OrderEvent;
import com.srikar.kafka.model.OrderStatus;
import com.srikar.kafka.service.OrderProcessingService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * OrderConsumer listens to Kafka topics and processes order events.
 *
 * Each consumer method represents a processing stage in the pipeline:
 *
 *  1. orderCreatedListener  — validates and transitions order to PROCESSING
 *  2. orderProcessingListener — fulfils the order, transitions to COMPLETED or FAILED
 *  3. orderCompletedListener — handles post-completion actions (notifications, analytics)
 *  4. orderFailedListener   — handles failure alerting and potential retry logic
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderConsumer {

    private final OrderProcessingService processingService;

    /**
     * Stage 1: Consume from order.created topic.
     * Validates the order and kicks off processing.
     */
    @KafkaListener(
            topics = "${kafka.topics.order-created}",
            groupId = "${spring.kafka.consumer.group-id}",
            concurrency = "${kafka.consumer.concurrency}"
    )
    public void orderCreatedListener(
            ConsumerRecord<String, OrderEvent> record) {

        OrderEvent event = record.value();
        log.info("==> [ORDER CREATED] Received | orderId: {} | partition: {} | offset: {}",
                event.getOrderId(), record.partition(), record.offset());

        try {
            processingService.processNewOrder(event);
            log.info("<== [ORDER CREATED] Processed successfully | orderId: {}", event.getOrderId());
        } catch (Exception e) {
            log.error("!!! [ORDER CREATED] Processing failed | orderId: {} | error: {}",
                    event.getOrderId(), e.getMessage(), e);
        }
    }

    /**
     * Stage 2: Consume from order.processing topic.
     * Simulates fulfilment — inventory check, payment, shipping.
     */
    @KafkaListener(
            topics = "${kafka.topics.order-processing}",
            groupId = "${spring.kafka.consumer.group-id}",
            concurrency = "${kafka.consumer.concurrency}"
    )
    public void orderProcessingListener(
            ConsumerRecord<String, OrderEvent> record) {

        OrderEvent event = record.value();
        log.info("==> [ORDER PROCESSING] Received | orderId: {} | partition: {} | offset: {}",
                event.getOrderId(), record.partition(), record.offset());

        try {
            processingService.fulfillOrder(event);
            log.info("<== [ORDER PROCESSING] Fulfilled | orderId: {}", event.getOrderId());
        } catch (Exception e) {
            log.error("!!! [ORDER PROCESSING] Fulfillment failed | orderId: {} | error: {}",
                    event.getOrderId(), e.getMessage(), e);
            processingService.failOrder(event, e.getMessage());
        }
    }

    /**
     * Stage 3: Consume from order.completed topic.
     * Handles post-completion actions — analytics, notifications.
     */
    @KafkaListener(
            topics = "${kafka.topics.order-completed}",
            groupId = "order-analytics-group"
    )
    public void orderCompletedListener(
            ConsumerRecord<String, OrderEvent> record) {

        OrderEvent event = record.value();
        log.info("✓ [ORDER COMPLETED] | orderId: {} | total: ${} | customer: {}",
                event.getOrderId(), event.getTotalAmount(), event.getCustomerId());

        // In a real system: trigger notifications, update analytics, loyalty points etc.
        processingService.handleOrderCompletion(event);
    }

    /**
     * Stage 4: Consume from order.failed topic.
     * Handles alerting, dead letter queuing, and retry decisions.
     */
    @KafkaListener(
            topics = "${kafka.topics.order-failed}",
            groupId = "order-failure-group"
    )
    public void orderFailedListener(
            ConsumerRecord<String, OrderEvent> record) {

        OrderEvent event = record.value();
        log.warn("✗ [ORDER FAILED] | orderId: {} | reason: {} | customer: {}",
                event.getOrderId(), event.getFailureReason(), event.getCustomerId());

        // In a real system: send alert, trigger retry, notify customer
        processingService.handleOrderFailure(event);
    }
}
