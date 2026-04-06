package com.srikar.kafka.model;

import lombok.*;
import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * OrderEvent is the Kafka message payload published to topics.
 * Decoupled from the JPA entity to give flexibility in
 * what data is shared across the event pipeline.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderEvent {

    private String orderId;
    private String customerId;
    private String productId;
    private String productName;
    private Integer quantity;
    private BigDecimal price;
    private BigDecimal totalAmount;
    private OrderStatus status;
    private String shippingAddress;
    private String failureReason;
    private LocalDateTime timestamp;
    private String eventSource;

    /**
     * Factory method to create an OrderEvent from an Order entity.
     */
    public static OrderEvent fromOrder(Order order, String source) {
        return OrderEvent.builder()
                .orderId(order.getOrderId())
                .customerId(order.getCustomerId())
                .productId(order.getProductId())
                .productName(order.getProductName())
                .quantity(order.getQuantity())
                .price(order.getPrice())
                .totalAmount(order.getTotalAmount())
                .status(order.getStatus())
                .shippingAddress(order.getShippingAddress())
                .failureReason(order.getFailureReason())
                .timestamp(LocalDateTime.now())
                .eventSource(source)
                .build();
    }
}
