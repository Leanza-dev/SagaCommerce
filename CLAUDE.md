# CLAUDE.md - SagaCommerce AI Guide

This document establishes the governance, architectural, and developmental guidelines for any AI agent operating within the **SagaCommerce** repository. As the Tech Lead of this project, absolute compliance with the rules below is mandatory.

---

## 🏗️ Architectural Guidelines (Java, Spring & Kafka)

**SagaCommerce** is a distributed transactional ecosystem structured in microservices using Java, Spring Boot, Spring Cloud, and Apache Kafka, applying the Choreographed SAGA distributed transactional pattern.

*   **Event-Driven Communication:** Use of Apache Kafka topics for state coordination and compensating transactions.
*   **Strict Idempotency:** Robust mechanisms to ensure that duplicate Kafka messages do not cause side effects in Production databases.
*   **Persistence Layer:** Spring Data JPA / Hibernate configured efficiently for short transactions.

---

## 🚫 Unbreakable Rules (Guardrails)

1.  **No Blocking I/O in Transactions:** No external blocking network operations (REST/gRPC external HTTP calls) may be made from within the context of an active Spring transaction (`@Transactional`).
2.  **Mandatory Idempotency Handling:** Kafka consumers must validate and persist the idempotency identifier atomically in the database before processing any business logic.
3.  **No Manual Threads without Lifecycle:** Do not instantiate `Thread` or use generic executors recklessly. Use Spring-managed pools (`ThreadPoolTaskExecutor`) or official asynchronous components.
4.  **Fallback-Based Resilience:** All Kafka integrations must have retry policies (`RetryTemplate` or DLT topics) configured to ensure that no distributed transaction fails silently.

---

## 🛠️ Frequent Commands

*   **Compile & Install:** `mvn clean install`
*   **Compile Without Tests:** `mvn clean package -DskipTests`
*   **Run Tests:** `mvn test`
*   **Run Spring Projects:** `mvn spring-boot:run` in each microservice directory.
*   **Linter/Formatting:** `mvn spotless:apply` (if configured) or basic Java style checks.
