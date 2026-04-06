package com.srikar.kafka.service;

import com.srikar.kafka.model.*;
import com.srikar.kafka.producer.OrderProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import jakarta.persistence.*;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

/**
 * Repository for Order persistence.
 */
@Repository
interface OrderRepository extends JpaRepository<Order, Long> {
    Optional<Order> findByOrderId(String orderId);
    List<Order> findByStatus(OrderStatus status);
    List<Order> findByCustomerId(String customerId);
}

/**
 * OrderService orchestrates the full order lifecycle:
 *
 *  createOrder()      → Saves to DB + publishes to order.created
 *  processNewOrder()  → Validates + publishes to order.processing
 *  fulfillOrder()     → Simulates fulfilment + publishes to order.completed
 *  failOrder()        → Marks as failed + publishes to order.failed
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final OrderProducer orderProducer;

    /**
     * Creates a new order, persists it, and publishes to Kafka.
     * Entry point for the entire pipeline.
     */
    @Transactional
    public Order createOrder(Order order) {
        log.info("Creating order for customer: {} | product: {}",
                order.getCustomerId(), order.getProductId());

        Order savedOrder = orderRepository.save(order);

        // Publish to Kafka — kicks off the processing pipeline
        OrderEvent event = OrderEvent.fromOrder(savedOrder, "OrderService");
        orderProducer.publishOrderCreated(event);

        log.info("Order created and published | orderId: {}", savedOrder.getOrderId());
        return savedOrder;
    }

    /**
     * Retrieves all orders.
     */
    public List<Order> getAllOrders() {
        return orderRepository.findAll();
    }

    /**
     * Retrieves a single order by its business ID.
     */
    public Optional<Order> getOrderById(String orderId) {
        return orderRepository.findByOrderId(orderId);
    }

    /**
     * Retrieves all orders for a given customer.
     */
    public List<Order> getOrdersByCustomer(String customerId) {
        return orderRepository.findByCustomerId(customerId);
    }

    /**
     * Retrieves orders filtered by status.
     */
    public List<Order> getOrdersByStatus(OrderStatus status) {
        return orderRepository.findByStatus(status);
    }

    /**
     * Updates order status in the database.
     */
    @Transactional
    public Order updateOrderStatus(String orderId, OrderStatus status, String failureReason) {
        Order order = orderRepository.findByOrderId(orderId)
                .orElseThrow(() -> new RuntimeException("Order not found: " + orderId));

        order.setStatus(status);
        if (failureReason != null) {
            order.setFailureReason(failureReason);
        }

        return orderRepository.save(order);
    }
}
