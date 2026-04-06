package com.srikar.kafka.controller;

import com.srikar.kafka.model.Order;
import com.srikar.kafka.model.OrderStatus;
import com.srikar.kafka.service.OrderService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

/**
 * REST API for the Order Processing Pipeline.
 *
 * Endpoints:
 *   POST   /api/orders              — Create a new order (enters Kafka pipeline)
 *   GET    /api/orders              — Get all orders
 *   GET    /api/orders/{orderId}    — Get order by ID
 *   GET    /api/orders/customer/{id} — Get orders by customer
 *   GET    /api/orders/status/{s}  — Get orders by status
 */
@Slf4j
@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
@CrossOrigin(origins = "*")
public class OrderController {

    private final OrderService orderService;

    /**
     * Create a new order — this is the entry point into the Kafka pipeline.
     *
     * Example request body:
     * {
     *   "customerId": "CUST-001",
     *   "productId": "PROD-123",
     *   "productName": "MacBook Pro",
     *   "quantity": 1,
     *   "price": 1999.99,
     *   "shippingAddress": "123 Main St, Queens, NY 11101"
     * }
     */
    @PostMapping
    public ResponseEntity<Map<String, Object>> createOrder(@Valid @RequestBody Order order) {
        log.info("REST: Creating order for customer: {}", order.getCustomerId());

        Order created = orderService.createOrder(order);

        return ResponseEntity.status(HttpStatus.CREATED).body(Map.of(
                "success", true,
                "message", "Order created and entered processing pipeline",
                "orderId", created.getOrderId(),
                "status", created.getStatus(),
                "totalAmount", created.getTotalAmount()
        ));
    }

    /**
     * Get all orders.
     */
    @GetMapping
    public ResponseEntity<List<Order>> getAllOrders() {
        return ResponseEntity.ok(orderService.getAllOrders());
    }

    /**
     * Get a specific order by its business order ID.
     */
    @GetMapping("/{orderId}")
    public ResponseEntity<?> getOrder(@PathVariable String orderId) {
        return orderService.getOrderById(orderId)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    /**
     * Get all orders for a specific customer.
     */
    @GetMapping("/customer/{customerId}")
    public ResponseEntity<List<Order>> getOrdersByCustomer(@PathVariable String customerId) {
        return ResponseEntity.ok(orderService.getOrdersByCustomer(customerId));
    }

    /**
     * Get orders filtered by status — useful for monitoring pipeline stages.
     */
    @GetMapping("/status/{status}")
    public ResponseEntity<List<Order>> getOrdersByStatus(@PathVariable OrderStatus status) {
        return ResponseEntity.ok(orderService.getOrdersByStatus(status));
    }

    /**
     * Health check endpoint.
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        return ResponseEntity.ok(Map.of(
                "status", "UP",
                "service", "Kafka Order Pipeline",
                "author", "Srikar Reddy Gundam"
        ));
    }
}
