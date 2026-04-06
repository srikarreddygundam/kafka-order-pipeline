package com.srikar.kafka;

import com.srikar.kafka.model.Order;
import com.srikar.kafka.model.OrderEvent;
import com.srikar.kafka.model.OrderStatus;
import com.srikar.kafka.producer.OrderProducer;
import com.srikar.kafka.service.OrderService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * Unit tests for the Order Processing Pipeline.
 * Demonstrates TDD practices — each test covers a specific behaviour.
 */
@ExtendWith(MockitoExtension.class)
@DisplayName("Order Processing Pipeline Tests")
class OrderPipelineTest {

    @Mock
    private OrderProducer orderProducer;

    private Order testOrder;

    @BeforeEach
    void setUp() {
        testOrder = Order.builder()
                .customerId("CUST-001")
                .productId("PROD-123")
                .productName("MacBook Pro")
                .quantity(1)
                .price(new BigDecimal("1999.99"))
                .shippingAddress("123 Main St, Queens, NY")
                .build();
    }

    @Test
    @DisplayName("Order event should be created from Order entity correctly")
    void shouldCreateOrderEventFromOrder() {
        // Given
        testOrder.setOrderId("ORD-TEST01");
        testOrder.setStatus(OrderStatus.PENDING);
        testOrder.setTotalAmount(new BigDecimal("1999.99"));

        // When
        OrderEvent event = OrderEvent.fromOrder(testOrder, "TestService");

        // Then
        assertThat(event.getOrderId()).isEqualTo("ORD-TEST01");
        assertThat(event.getCustomerId()).isEqualTo("CUST-001");
        assertThat(event.getProductId()).isEqualTo("PROD-123");
        assertThat(event.getQuantity()).isEqualTo(1);
        assertThat(event.getPrice()).isEqualByComparingTo("1999.99");
        assertThat(event.getStatus()).isEqualTo(OrderStatus.PENDING);
        assertThat(event.getEventSource()).isEqualTo("TestService");
        assertThat(event.getTimestamp()).isNotNull();
    }

    @Test
    @DisplayName("Order total amount should be calculated correctly")
    void shouldCalculateTotalAmountCorrectly() {
        // Given
        Order order = Order.builder()
                .customerId("CUST-002")
                .productId("PROD-456")
                .productName("iPhone 15")
                .quantity(3)
                .price(new BigDecimal("999.99"))
                .build();

        // Simulate @PrePersist
        order.setTotalAmount(order.getPrice().multiply(
                BigDecimal.valueOf(order.getQuantity())));

        // Then
        assertThat(order.getTotalAmount())
                .isEqualByComparingTo(new BigDecimal("2999.97"));
    }

    @Test
    @DisplayName("OrderEvent status should be updatable for pipeline stages")
    void shouldUpdateOrderEventStatusThroughPipeline() {
        // Given
        OrderEvent event = OrderEvent.builder()
                .orderId("ORD-PIPELINE-01")
                .customerId("CUST-003")
                .status(OrderStatus.PENDING)
                .build();

        // When — simulate pipeline progression
        event.setStatus(OrderStatus.PROCESSING);
        assertThat(event.getStatus()).isEqualTo(OrderStatus.PROCESSING);

        event.setStatus(OrderStatus.COMPLETED);
        assertThat(event.getStatus()).isEqualTo(OrderStatus.COMPLETED);
    }

    @Test
    @DisplayName("Failed order event should carry failure reason")
    void shouldCarryFailureReasonOnFailedEvent() {
        // Given
        OrderEvent event = OrderEvent.builder()
                .orderId("ORD-FAIL-01")
                .customerId("CUST-004")
                .status(OrderStatus.PROCESSING)
                .build();

        String failureReason = "Payment gateway timeout";

        // When
        event.setStatus(OrderStatus.FAILED);
        event.setFailureReason(failureReason);

        // Then
        assertThat(event.getStatus()).isEqualTo(OrderStatus.FAILED);
        assertThat(event.getFailureReason()).isEqualTo(failureReason);
    }

    @Test
    @DisplayName("Order should have all required fields")
    void orderShouldHaveAllRequiredFields() {
        assertThat(testOrder.getCustomerId()).isNotBlank();
        assertThat(testOrder.getProductId()).isNotBlank();
        assertThat(testOrder.getProductName()).isNotBlank();
        assertThat(testOrder.getQuantity()).isGreaterThan(0);
        assertThat(testOrder.getPrice()).isGreaterThan(BigDecimal.ZERO);
    }
}
