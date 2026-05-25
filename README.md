# SagaCommerce 🛒

**A Saga orchestration implementation in Java/Spring — distributed transactions across Kafka-connected services, with outbox pattern and idempotency guards.**

![Java](https://img.shields.io/badge/Language-Java-red.svg)
![Spring](https://img.shields.io/badge/Framework-Spring%20Boot-green.svg)
![Kafka](https://img.shields.io/badge/Messaging-Apache%20Kafka-black.svg)
![Architecture](https://img.shields.io/badge/Pattern-Saga%20Orchestration-blue.svg)

---

## The problem this solves

In a monolith, you wrap everything in a DB transaction and call it a day. In a distributed system, you can't — each service has its own database, and there's no global transaction manager that works across service boundaries without becoming a bottleneck.

The Saga pattern is the standard answer: break the transaction into a sequence of local transactions, each triggering the next via events. If a step fails, you emit compensating transactions to undo what already succeeded.

The hard part isn't the happy path. It's the failure path — specifically:
- What do you do when `InventoryService` fails after `PaymentService` already reserved funds?
- What happens when Kafka delivers a compensation event twice (at-least-once delivery)?

This project implements the orchestration variant, where a central coordinator (`OrderSagaCoordinator`) owns the state machine and makes the flow explicit and debuggable.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                  SAGA ORCHESTRATION FLOW                     │
│                                                             │
│  HTTP POST /orders                                          │
│       │                                                     │
│       ▼                                                     │
│  ┌─────────────────────┐                                    │
│  │  OrderSagaCoord.    │  ← Central Orchestrator            │
│  │  (State Machine)    │                                    │
│  └──────────┬──────────┘                                    │
│             │                                               │
│    ┌────────┼────────┐                                      │
│    ▼        ▼        ▼                                      │
│  Kafka   Kafka    Kafka   (async event channels)            │
│    │        │        │                                      │
│    ▼        ▼        ▼                                      │
│ Payment  Inventory  (future services)                       │
│ Service  Service                                            │
│    │        │                                               │
│    └────────┘                                               │
│         │  SUCCESS / FAILURE events                         │
│         ▼                                                   │
│  OrderSagaCoord. (receives reply, transitions state)        │
│         │                                                   │
│         ▼  On failure → emit COMPENSATE_PAYMENT event       │
│  PaymentService rolls back → ORDER marked CANCELLED         │
└─────────────────────────────────────────────────────────────┘
```

### Orchestrator (`OrderSagaCoordinator.java`)

A Spring `@Service` that:
1. Starts the saga by writing to the outbox (not directly to Kafka — avoids dual-write)
2. Listens for reply events via `@KafkaListener`
3. On success, proceeds to next step
4. On failure, emits a compensating transaction to undo completed steps

### Outbox Pattern

Instead of writing to Kafka directly (which creates a dual-write risk between DB and broker), the coordinator writes to an `OutboxEvent` table in the same DB transaction. A separate relay picks up outbox events and publishes them to Kafka. This guarantees exactly-once semantics from the application's perspective.

### Idempotency (`IdempotencyService`)

Kafka guarantees at-least-once delivery. Without idempotency guards, a retried compensation event could double-refund a customer. Each handler checks an `event_id + event_type` key before processing — duplicate deliveries are silently acknowledged.

---

## Tech Stack

| Layer | Technology | Why |
|---|---|---|
| Language | Java 17 | Strong type system for explicit state modeling |
| Framework | Spring Boot 3 | Kafka integration + DI |
| Messaging | Apache Kafka | Durable, replayable event log |
| Testing | JUnit 5 + Mockito | State machine transition tests in isolation |

---

## Project Structure

```
SagaCommerce/
├── src/main/java/com/leanza/sagacommerce/
│   ├── OrderSagaCoordinator.java   # Core orchestrator
│   └── model/
│       ├── OrderEvent.java          # Typed event definitions
│       └── OrderStatus.java         # State enum: PENDING → CONFIRMED | CANCELLED
├── src/test/java/
│   └── OrderSagaCoordinatorTest.java
└── pom.xml
```

---

## Roadmap

- [ ] HTTP API for order creation and status polling
- [ ] Persistent order store (PostgreSQL)
- [ ] Chaos testing: Kafka partition failures mid-saga
- [ ] Full Outbox relay worker (scheduler-based)
