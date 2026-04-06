# Kafka Order Processing Pipeline

A real-time, event-driven order processing system built with **Java 17**, **Spring Boot 3**, and **Apache Kafka**.

Built by [Srikar Reddy Gundam](https://srikarreddygundam.github.io) — Backend Engineer with 5+ years of experience in Java, Spring Boot, and distributed systems.

---

## Architecture

Orders flow through a multi-stage Kafka pipeline:

```
[REST API] ──► order.created ──► [Stage 1: Validator]
                                        │
                                        ▼
                                 order.processing ──► [Stage 2: Fulfillment]
                                                              │
                                          ┌───────────────────┤
                                          ▼                   ▼
                                   order.completed      order.failed
                                          │                   │
                                  [Analytics/Notify]   [Alert/Retry]
```

Each stage is a separate Kafka consumer — decoupled, independently scalable.

---

## Tech Stack

| Technology | Purpose |
|---|---|
| Java 17 | Primary language |
| Spring Boot 3.2 | Application framework |
| Apache Kafka | Event streaming & messaging |
| Spring Kafka | Kafka integration |
| Spring Data JPA | Database persistence |
| MySQL 8 | Order storage |
| Docker & Docker Compose | Local infrastructure |
| JUnit 5 + Mockito | Unit testing |
| Maven | Build tooling |

---

## Key Features

- **Event-driven pipeline** — orders flow asynchronously through processing stages via Kafka topics
- **Partition keying** — order ID used as Kafka key to guarantee event ordering per order
- **Concurrent consumers** — 3 concurrent consumer threads per topic for parallel processing
- **Error handling** — automatic failure detection with dedicated `order.failed` topic
- **Idempotent producer** — configured with `enable.idempotence=true` to prevent duplicate messages
- **REST API** — full CRUD API to create and query orders
- **Kafka UI** — visual dashboard at `localhost:8090` to monitor topics and messages
- **Comprehensive logging** — structured logs at every pipeline stage for full observability

---

## Getting Started

### Prerequisites
- Java 17+
- Maven 3.8+
- Docker & Docker Compose

### 1. Start Infrastructure

```bash
docker-compose up -d
```

This starts:
- **Kafka** on `localhost:9092`
- **Kafka UI** on `localhost:8090`
- **MySQL** on `localhost:3306`

### 2. Run the Application

```bash
mvn spring-boot:run
```

### 3. Create an Order

```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "CUST-001",
    "productId": "PROD-123",
    "productName": "MacBook Pro",
    "quantity": 1,
    "price": 1999.99,
    "shippingAddress": "123 Main St, Queens, NY 11101"
  }'
```

Response:
```json
{
  "success": true,
  "message": "Order created and entered processing pipeline",
  "orderId": "ORD-A1B2C3D4",
  "status": "PENDING",
  "totalAmount": 1999.99
}
```

### 4. Monitor the Pipeline

Watch the logs to see the order flow through all 4 stages:

```
==> [ORDER CREATED]    Received | orderId: ORD-A1B2C3D4
<== [ORDER CREATED]    Processed successfully
==> [ORDER PROCESSING] Received | orderId: ORD-A1B2C3D4
<== [ORDER PROCESSING] Fulfilled
✓  [ORDER COMPLETED]  | orderId: ORD-A1B2C3D4 | total: $1999.99
```

Open Kafka UI at **http://localhost:8090** to see messages on each topic.

---

## API Reference

| Method | Endpoint | Description |
|---|---|---|
| POST | `/api/orders` | Create order (enters pipeline) |
| GET | `/api/orders` | Get all orders |
| GET | `/api/orders/{orderId}` | Get order by ID |
| GET | `/api/orders/customer/{id}` | Get orders by customer |
| GET | `/api/orders/status/{status}` | Filter by status |
| GET | `/api/orders/health` | Health check |

---

## Running Tests

```bash
mvn test
```

Tests cover:
- Order event creation from entity
- Total amount calculation
- Pipeline status progression
- Failure scenario handling

---

## Project Structure

```
src/main/java/com/srikar/kafka/
├── KafkaOrderPipelineApplication.java  # Entry point
├── config/
│   └── KafkaTopicConfig.java           # Topic definitions
├── controller/
│   └── OrderController.java            # REST endpoints
├── model/
│   ├── Order.java                      # JPA entity
│   ├── OrderEvent.java                 # Kafka message payload
│   └── OrderStatus.java               # Pipeline stages enum
├── producer/
│   └── OrderProducer.java              # Kafka publisher
├── consumer/
│   └── OrderConsumer.java              # Pipeline stage listeners
└── service/
    ├── OrderService.java               # Business logic + DB
    └── OrderProcessingService.java     # Pipeline orchestration
```

---

## Design Decisions

**Why use orderId as the Kafka partition key?**
All events for a given order land on the same partition, guaranteeing ordering within an order's lifecycle — critical for correct state transitions.

**Why separate OrderEvent from Order entity?**
Decoupling the Kafka payload from the JPA entity allows each to evolve independently. Not all Order fields need to be published across the wire.

**Why 3 partitions per topic?**
Matches the consumer concurrency setting (3 threads), enabling true parallel processing while maintaining per-order ordering.

---

## Author

**Srikar Reddy Gundam** — Backend Engineer  
[Portfolio](https://srikarreddygundam.github.io) · [GitHub](https://github.com/srikarreddygundam) · [LinkedIn](https://linkedin.com/in/srikar-reddy-25a34b317)
