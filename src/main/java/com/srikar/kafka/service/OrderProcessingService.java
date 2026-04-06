package com.srikar.kafka.service;

import com.srikar.kafka.model.*;
import com.srikar.kafka.producer.OrderProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.Random;

/**
 * OrderProcessingService handles each stage of the Kafka pipeline.
 *
 * In a production system, each stage would call downstream services
 * (inventory, payment gateway, shipping). Here we simulate those
 * with realistic logic and deliberate failure scenarios.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OrderProcessingService {

    private final OrderService orderService;
    private final OrderProducer orderProducer;
    private final Random random = new Random();

    /**
     * Stage 1: Validates a newly created order and transitions to PROCESSING.
     * Called by the order.created consumer.
     */
    @Transactional
    public void processNewOrder(OrderEvent event) {
        log.info("[Stage 1] Validating order: {}", event.getOrderId());

        // Simulate validation — check product availability, customer eligibility
        validateOrder(event);

        // Update DB status
        orderService.updateOrderStatus(event.getOrderId(), OrderStatus.PROCESSING, null);

        // Publish to next stage
        event.setStatus(OrderStatus.PROCESSING);
        orderProducer.publishOrderProcessing(event);

        log.info("[Stage 1] Order {} validated and forwarded to processing", event.getOrderId());
    }

    /**
     * Stage 2: Fulfils the order — inventory, payment, shipping.
     * Called by the order.processing consumer.
     */
    @Transactional
    public void fulfillOrder(OrderEvent event) {
        log.info("[Stage 2] Fulfilling order: {}", event.getOrderId());

        // Simulate processing time (100-500ms)
        simulateProcessingDelay();

        // Simulate occasional failures (10% failure rate) to demonstrate error handling
        if (shouldSimulateFailure()) {
            throw new RuntimeException("Payment gateway timeout — order could not be processed");
        }

        // Simulate inventory check
        checkInventory(event);

        // Simulate payment processing
        processPayment(event);

        // Mark as completed
        orderService.updateOrderStatus(event.getOrderId(), OrderStatus.COMPLETED, null);

        event.setStatus(OrderStatus.COMPLETED);
        orderProducer.publishOrderCompleted(event);

        log.info("[Stage 2] Order {} fulfilled successfully | total: ${}",
                event.getOrderId(), event.getTotalAmount());
    }

    /**
     * Handles order failure — updates DB and publishes to failed topic.
     */
    @Transactional
    public void failOrder(OrderEvent event, String reason) {
        log.warn("[FAILURE] Order {} failed: {}", event.getOrderId(), reason);

        orderService.updateOrderStatus(event.getOrderId(), OrderStatus.FAILED, reason);

        event.setStatus(OrderStatus.FAILED);
        event.setFailureReason(reason);
        orderProducer.publishOrderFailed(event);
    }

    /**
     * Stage 3: Post-completion handler.
     * In production: send confirmation email, update analytics, award loyalty points.
     */
    public void handleOrderCompletion(OrderEvent event) {
        log.info("[Stage 3] Post-completion processing for order: {} | ${}",
                event.getOrderId(), event.getTotalAmount());
        // Simulate: sendConfirmationEmail(event.getCustomerId(), event);
        // Simulate: updateAnalyticsDashboard(event);
        // Simulate: awardLoyaltyPoints(event.getCustomerId(), event.getTotalAmount());
    }

    /**
     * Stage 4: Failure handler.
     * In production: alert ops team, trigger retry, notify customer.
     */
    public void handleOrderFailure(OrderEvent event) {
        log.warn("[Stage 4] Failure handling for order: {} | reason: {}",
                event.getOrderId(), event.getFailureReason());
        // Simulate: sendFailureAlert(event);
        // Simulate: notifyCustomerOfFailure(event.getCustomerId(), event);
        // Simulate: scheduleRetry(event);
    }

    // ===================== Private helpers =====================

    private void validateOrder(OrderEvent event) {
        if (event.getQuantity() <= 0) {
            throw new IllegalArgumentException("Invalid quantity: " + event.getQuantity());
        }
        if (event.getPrice().compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("Invalid price: " + event.getPrice());
        }
        if (event.getCustomerId() == null || event.getCustomerId().isBlank()) {
            throw new IllegalArgumentException("Customer ID is required");
        }
    }

    private void checkInventory(OrderEvent event) {
        log.debug("Checking inventory for product: {} qty: {}",
                event.getProductId(), event.getQuantity());
        // Simulated inventory check
    }

    private void processPayment(OrderEvent event) {
        log.debug("Processing payment of ${} for customer: {}",
                event.getTotalAmount(), event.getCustomerId());
        // Simulated payment processing
    }

    private void simulateProcessingDelay() {
        try {
            Thread.sleep(100 + random.nextInt(400));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private boolean shouldSimulateFailure() {
        // 10% failure rate to demonstrate error handling
        return random.nextInt(10) == 0;
    }
}
