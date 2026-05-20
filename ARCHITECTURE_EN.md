# Engineering at Scale: SagaCommerce Architecture

Welcome to the SagaCommerce Architecture Decision Record (ADR). This document focuses on the architectural decisions taken to decouple transactions in a resilient e-commerce environment, preventing cascading failures and database connection pool exhaustion.

## 1. Decoupling Network I/O from ACID Transactions
In naive architectures, it is common to observe calls to external services (like a Kafka Publisher or an HTTP Client) placed inside a method annotated with `@Transactional`. This is a fatal anti-pattern: any latency spike in Kafka prevents the transaction from closing, locking the database connection. Under moderate load, the entire Connection Pool (HikariCP) is exhausted, bringing the microservice down.
- **The Solution (Implemented):** We leverage `TransactionSynchronizationManager` (specifically the `afterCommit` phase). The asynchronous event dispatch to the message broker is only triggered on the exact millisecond the database acknowledges the transaction commit.
- **Thread Isolation:** The network dispatch is strictly executed asynchronously (`whenComplete`), immediately liberating the Tomcat Thread and the database connection. We accept the trade-off of "At-Most-Once delivery" in the rare event of a critical JVM crash (Crash-stop mid-hook), as this architecture grants massive throughput with heavily reduced complexity (avoiding the operational overhead of Debezium or Outbox Polling).

## 2. Lock-Free Idempotency (DB-Level Constraints)
When consuming asynchronous messages in a Saga pattern, duplicates are inevitable due to network retries. Distributed systems must be idempotent.
- **Active Defense (Implemented):** We avoided the anti-pattern of in-memory checks (`if exists`) which fail catastrophically under multithreaded Race Conditions. We delegated the atomic exclusion guarantee directly to PostgreSQL's ACID properties via `Unique Constraints` on the event ID (`IdempotencyService`). If two concurrent Threads attempt to consume the same duplicate message, the database throws a `DataIntegrityViolationException`. We catch this exception silently and ACK the event, securely preventing double charges.

## 3. Resilient Choreography
Instead of relying on a highly coupled central orchestrator, we utilize a **Choreographed Saga Pattern** driven by Apache Kafka topics. This allows our Inventory, Payment, and Cart domains to operate independently, reacting solely to global system events (`ORDER_CREATED`, `PAYMENT_APPROVED`, etc.), effectively eliminating Single Points of Failure.
