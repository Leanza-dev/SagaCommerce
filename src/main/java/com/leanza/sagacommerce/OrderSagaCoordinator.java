package com.leanza.sagacommerce;

import com.leanza.sagacommerce.config.KafkaConfig;
import com.leanza.sagacommerce.model.OrderEvent;
import com.leanza.sagacommerce.service.IdempotencyService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@SuppressWarnings("null")
public class OrderSagaCoordinator {
    
    private static final Logger logger = LoggerFactory.getLogger(OrderSagaCoordinator.class);

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;
    private final IdempotencyService idempotencyService;

    public OrderSagaCoordinator(KafkaTemplate<String, OrderEvent> kafkaTemplate, IdempotencyService idempotencyService) {
        this.kafkaTemplate = kafkaTemplate;
        this.idempotencyService = idempotencyService;
    }

    public void startOrderSaga(OrderEvent event) {
        logger.info("Starting Saga for Order: {}", event.orderId());
        try {
            kafkaTemplate.send(KafkaConfig.TOPIC_ORDER_CREATED, event.orderId().toString(), event).get();
        } catch (Exception e) {
            logger.error("Failed to start saga", e);
            throw new RuntimeException("Kafka send failed", e);
        }
    }

    @KafkaListener(topics = KafkaConfig.TOPIC_PAYMENT_PROCESSED)
    @Transactional
    public void handlePaymentProcessed(OrderEvent event) {
        if (!idempotencyService.checkAndSave(event.eventId().toString() + "-PAYMENT_PROCESSED")) {
            return; // Duplicate, silent ack
        }
        logger.info("2. Payment processed for Order: {}. Proceeding to deduct inventory...", event.orderId());
    }

    @KafkaListener(topics = KafkaConfig.TOPIC_PAYMENT_FAILED)
    @Transactional
    public void handlePaymentFailed(OrderEvent event) {
        if (!idempotencyService.checkAndSave(event.eventId().toString() + "-PAYMENT_FAILED")) {
            return;
        }
        logger.error("SAGA ABORTED: Payment failed for Order: {}.", event.orderId());
    }

    @KafkaListener(topics = KafkaConfig.TOPIC_INVENTORY_DEDUCTED)
    @Transactional
    public void handleInventoryDeducted(OrderEvent event) {
        if (!idempotencyService.checkAndSave(event.eventId().toString() + "-INVENTORY_DEDUCTED")) {
            return;
        }
        logger.info("3. Inventory deducted. SAGA COMPLETED successfully for Order: {}", event.orderId());
    }

    @KafkaListener(topics = KafkaConfig.TOPIC_INVENTORY_FAILED)
    @Transactional
    public void handleInventoryFailed(OrderEvent event) {
        if (!idempotencyService.checkAndSave(event.eventId().toString() + "-INVENTORY_FAILED")) {
            return; // Inbox Pattern: Duplicate Delivery
        }
        
        logger.warn("SAGA FAILED at inventory stage for Order: {}. Initiating COMPENSATING TRANSACTION...", event.orderId());
        compensatePayment(event);
    }

    private void compensatePayment(OrderEvent event) {
        logger.info("COMPENSATION: Publishing refund command for Order: {} (Reversing Payment)", event.orderId());
        try {
            // Síncrono (.get()) garante rollback da transação (Inbox) caso o broker caia neste milissegundo.
            kafkaTemplate.send(KafkaConfig.TOPIC_PAYMENT_REFUND, event.orderId().toString(), event).get();
        } catch (Exception e) {
            logger.error("Failed to emit compensation for Order: {}", event.orderId(), e);
            throw new RuntimeException("Compensation dispatch failed. Transaction rolled back.", e);
        }
    }
}
