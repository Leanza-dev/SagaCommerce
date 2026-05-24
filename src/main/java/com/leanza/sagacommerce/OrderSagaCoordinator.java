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
import com.leanza.sagacommerce.model.OutboxEvent;
import com.leanza.sagacommerce.repository.OutboxRepository;
import com.fasterxml.jackson.databind.ObjectMapper;

@Service
@SuppressWarnings("null")
public class OrderSagaCoordinator {
    
    private static final Logger logger = LoggerFactory.getLogger(OrderSagaCoordinator.class);

    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;
    private final IdempotencyService idempotencyService;

    public OrderSagaCoordinator(OutboxRepository outboxRepository, ObjectMapper objectMapper, IdempotencyService idempotencyService) {
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
        this.idempotencyService = idempotencyService;
    }

    @Transactional
    public void startOrderSaga(OrderEvent event) {
        logger.info("Starting Saga for Order (Outbox): {}", event.orderId());
        try {
            String payload = objectMapper.writeValueAsString(event);
            OutboxEvent outboxEvent = new OutboxEvent(
                KafkaConfig.TOPIC_ORDER_CREATED,
                event.orderId().toString(),
                payload
            );
            outboxRepository.save(outboxEvent);
            logger.info("Outbox event saved for Order: {}", event.orderId());
        } catch (Exception e) {
            logger.error("Failed to serialize and save saga outbox event for order: " + event.orderId(), e);
            throw new RuntimeException("Outbox serialization failed", e);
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
        logger.info("COMPENSATION: Preparing refund command for Order: {} (Reversing Payment via Outbox)", event.orderId());
        try {
            String payload = objectMapper.writeValueAsString(event);
            OutboxEvent outboxEvent = new OutboxEvent(
                KafkaConfig.TOPIC_PAYMENT_REFUND,
                event.orderId().toString(),
                payload
            );
            outboxRepository.save(outboxEvent);
            logger.info("Compensation Outbox event saved for Order: {}", event.orderId());
        } catch (Exception e) {
            logger.error("Failed to serialize and save compensation outbox event for order: " + event.orderId(), e);
            throw new RuntimeException("Outbox serialization failed for compensation", e);
        }
    }
}
