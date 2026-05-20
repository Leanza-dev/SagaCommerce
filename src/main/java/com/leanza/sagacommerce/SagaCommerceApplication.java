package com.leanza.sagacommerce;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Entry point of SagaCommerce — a distributed transactional microservice
 * implementing the SAGA Choreography pattern with Apache Kafka and Spring Boot.
 *
 * Architecture:
 * - Kafka consumer listens for domain events (INVENTORY_FAILED, etc.)
 * - OrderSagaCoordinator coordinates compensating transactions
 * - IdempotencyService prevents duplicate processing (at-least-once delivery)
 */
@SpringBootApplication
public class SagaCommerceApplication {

    public static void main(String[] args) {
        SpringApplication.run(SagaCommerceApplication.class, args);
    }
}
