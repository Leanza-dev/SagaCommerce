# Engineering at Scale: SagaCommerce Architecture

Welcome to the SagaCommerce *Architecture Decision Record* (ADR). This document focuses on the decisions made to decouple transactions in a resilient e-commerce environment, avoiding failure cascades and database connection exhaustion.

## 1. Decoupling Network I/O and ACID Transactions
In naive architectures, it is common to observe calls to external services (such as a Kafka Publisher or an HTTP Client) within a method annotated with `@Transactional`. This is a fatal anti-pattern: any latency spike in Kafka would block the transaction from closing, locking the database connection. Under moderate load, the entire *Connection Pool* (HikariCP) would be exhausted, taking the service down.
- **The Solution (Implemented):** We use the `TransactionSynchronizationManager` (`afterCommit` phase). The dispatch of the asynchronous event to the message broker is only triggered in the exact millisecond after the database confirms the *commit* of the transaction.
- **Thread Isolation:** The network dispatch is strictly asynchronous (`whenComplete`), freeing the Tomcat *Thread* and the database connection immediately. We accept the *trade-off* of "At-Most-Once delivery" in critical JVM crashes (Crash-stop in the middle of the *hook*), as this architecture provides massive *throughput* with reduced complexity (eliminating the heavy maintenance of a *Debezium* or an Outbox Pattern *Polling* mechanism).

## 2. Lock-Free Idempotency (DB-Level Constraints)
In the consumption of asynchronous messages within the Saga pattern, duplicates are inevitable due to network failures. Distributed systems must be idempotent.
- **The Defense (Implemented):** We avoid the anti-pattern of doing in-memory checks (`if exists`) which fail against *Race Conditions* in *multithreaded* environments. We delegate the atomic exclusion guarantee directly to the ACID properties of PostgreSQL using `Unique Constraints` on the event *ID* (`IdempotencyService`). If two *Threads* consume the same duplicate message simultaneously, the database will throw a `DataIntegrityViolationException`. We catch the exception silently and mark the event as processed, avoiding double charging of payments.

## 3. Resilient Choreography
Instead of relying on a central, tightly-coupled orchestrator, we use a **Choreographed Saga Pattern** running on top of Apache Kafka topics. This allows the Inventory, Payment, and Cart services to operate independently, reacting only to global system events (`ORDER_CREATED`, `PAYMENT_APPROVED`, etc.), mitigating "Single Points of Failure".
