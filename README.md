# SagaCommerce 🛒

📚 **Deep Dive Technical Resources:**
*   [**System Architecture Blueprint (ARCHITECTURE.md)**](./ARCHITECTURE.md) — Distributed transactional SAGA orchestration, Kafka event structures, network resilience models.
*   [**Governança & Manual da IA (CLAUDE.md)**](./CLAUDE.md) — Regras corporativas, guardrails de transações Java/Spring e governança de IA.

**An advanced architectural case study in distributed transactions — implementing the Saga Orchestration pattern in Java/Spring to explore eventual consistency, atomic state transitions, and failure compensation without two-phase commit.**

![Java](https://img.shields.io/badge/Language-Java-red.svg)
![Spring](https://img.shields.io/badge/Framework-Spring%20Boot-green.svg)
![Kafka](https://img.shields.io/badge/Messaging-Apache%20Kafka-black.svg)
![Architecture](https://img.shields.io/badge/Pattern-Saga%20Orchestration-blue.svg)

---

## 🎯 Engineering Objectives

Distributed transactions are one of the hardest problems in software engineering. The classic solution — Two-Phase Commit (2PC) — introduces a synchronous coordinator that becomes a single point of failure and a bottleneck under load.

This project was built to understand a better answer: **the Saga pattern**. Can we guarantee data consistency across multiple services without ever locking all of them at once?

**Core challenges explored:**
- **Atomic state transitions**: How do you ensure an `Order` moves from `PENDING → PAYMENT_RESERVED → STOCK_DEDUCTED → CONFIRMED` without corrupting intermediate states under concurrent events? (`OrderStatus` enum with strict transition guards)
- **Compensation logic**: When `InventoryService` fails after `PaymentService` already reserved funds, how do you trigger a precise rollback of only the completed steps — not all of them?
- **Idempotency via Inbox Pattern**: Kafka guarantees at-least-once delivery. Without idempotency guards, a retried compensation event can double-refund a customer. How do you prevent that?
- **Choreography vs. Orchestration**: This project uses an **Orchestrator** (a central `OrderSagaCoordinator`) to make the flow explicit and debuggable — a deliberate architectural choice with real tradeoffs.

> Built as a self-directed study in distributed systems patterns — translating the theory of Helland's "Life Beyond Distributed Transactions" into a working, testable implementation.

---

## Architecture Overview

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

The heart of the system. A Spring `@Service` that:
1. Receives an order creation command and begins the saga
2. Publishes events to the appropriate Kafka topic for each step
3. Consumes reply events from downstream services
4. Transitions the `OrderStatus` state machine accordingly
5. On failure, emits precise **Compensating Transaction** events

State transitions are guarded — illegal transitions throw exceptions, making invalid state sequences detectable in tests.

### Event Model (`model/OrderEvent.java`)

All inter-service communication happens through typed events over Kafka topics:
- `order.payment.request` → `order.payment.reply`
- `order.inventory.request` → `order.inventory.reply`
- `order.compensate.payment` → triggered on downstream failure

### Idempotency

Compensation events are designed for **at-least-once** delivery. Each handler checks whether a compensation has already been applied before executing — preventing double-refunds on Kafka retries (Inbox Pattern approach).

---

## Tech Stack

| Layer | Technology | Why |
|---|---|---|
| Language | Java 17 | Strong type system for explicit state modeling |
| Framework | Spring Boot 3 | Mature ecosystem for Kafka integration & DI |
| Messaging | Apache Kafka | Durable, replayable event log — critical for compensation |
| Testing | JUnit 5 + Mockito | Verify state machine transitions in isolation |

---

## Project Structure

```
SagaCommerce/
├── src/main/java/com/leanza/sagacommerce/
│   ├── OrderSagaCoordinator.java   # Core orchestrator — publishes commands, handles replies
│   └── model/
│       ├── OrderEvent.java          # Typed event definitions for inter-service messaging
│       └── OrderStatus.java         # State enum: PENDING → CONFIRMED | CANCELLED
├── src/test/java/
│   └── OrderSagaCoordinatorTest.java # State machine transition tests
└── pom.xml
```

---

## Roadmap

- [ ] HTTP API for order creation and status polling
- [ ] Persistent order store (PostgreSQL)
- [ ] Full Inbox Pattern implementation for idempotency
- [ ] Chaos testing: simulate Kafka partition failures mid-saga
- [ ] Outbox Pattern to prevent dual-write between DB and Kafka

---

*Pedro Leanza — CS Student · AI-Augmented Engineering · Distributed Systems*
