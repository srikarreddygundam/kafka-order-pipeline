package com.srikar.kafka.model;

/**
 * Represents the lifecycle stages of an order through the Kafka pipeline.
 *
 * PENDING    → Initial state when order is created
 * PROCESSING → Order is being validated and processed
 * COMPLETED  → Order successfully fulfilled
 * FAILED     → Order failed at some stage
 * CANCELLED  → Order was cancelled by customer
 */
public enum OrderStatus {
    PENDING,
    PROCESSING,
    COMPLETED,
    FAILED,
    CANCELLED
}
