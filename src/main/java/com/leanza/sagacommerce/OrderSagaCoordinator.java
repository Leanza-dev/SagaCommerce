package com.leanza.sagacommerce;

import com.leanza.sagacommerce.config.KafkaConfig;
import com.leanza.sagacommerce.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * Orchestrator for the Order Saga.
 * This class coordinates the Saga pattern using asynchronous event-driven architecture.
 * It publishes commands and listens to domain events to move the state machine forward
 * or execute compensating transactions if failures occur.
 */
@Service
public class OrderSagaCoordinator {
    
    private static final Logger logger = LoggerFactory.getLogger(OrderSagaCoordinator.class);

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    public OrderSagaCoordinator(KafkaTemplate<String, OrderEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Entry point to start the saga.
     */
    public void startOrderSaga(OrderEvent event) {
        logger.info("Starting Saga for Order: {}", event.orderId());
        logger.info("1. Emitting order-created event to reserve payment...");
        kafkaTemplate.send(KafkaConfig.TOPIC_ORDER_CREATED, event.orderId().toString(), event);
    }

    /**
     * Happy Path Step 2: Payment succeeded, move to Inventory.
     */
    @KafkaListener(topics = KafkaConfig.TOPIC_PAYMENT_PROCESSED)
    public void handlePaymentProcessed(OrderEvent event) {
        logger.info("2. Payment processed for Order: {}. Proceeding to deduct inventory...", event.orderId());
        // In a real system, we'd emit a command to inventory service here.
        // For demonstration of the orchestration flow, we assume the inventory service listens to this topic directly
        // or we emit an "inventory-reserve" command.
    }

    /**
     * Failure Path Step 2: Payment failed, abort Saga.
     */
    @KafkaListener(topics = KafkaConfig.TOPIC_PAYMENT_FAILED)
    public void handlePaymentFailed(OrderEvent event) {
        logger.error("SAGA ABORTED: Payment failed for Order: {}. No compensation needed since saga just started.", event.orderId());
    }

    /**
     * Happy Path Step 3: Inventory deducted, Saga completes successfully.
     */
    @KafkaListener(topics = KafkaConfig.TOPIC_INVENTORY_DEDUCTED)
    public void handleInventoryDeducted(OrderEvent event) {
        logger.info("3. Inventory deducted. SAGA COMPLETED successfully for Order: {}", event.orderId());
    }

    /**
     * Failure Path Step 3: Inventory failed, trigger COMPENSATION (Refund Payment).
     */
    @KafkaListener(topics = KafkaConfig.TOPIC_INVENTORY_FAILED)
    public void handleInventoryFailed(OrderEvent event) {
        logger.warn("SAGA FAILED at inventory stage for Order: {}. Initiating COMPENSATING TRANSACTION...", event.orderId());
        compensatePayment(event);
    }

    private void compensatePayment(OrderEvent event) {
        logger.info("COMPENSATION: Publishing refund command for Order: {} (Reversing Payment)", event.orderId());
        kafkaTemplate.send(KafkaConfig.TOPIC_PAYMENT_REFUND, event.orderId().toString(), event);
    }
}
