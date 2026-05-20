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
        // Envia de forma assíncrona, e não trava
        kafkaTemplate.send(KafkaConfig.TOPIC_ORDER_CREATED, event.orderId().toString(), event)
            .whenComplete((result, ex) -> {
                if (ex != null) {
                    logger.error("Failed to start saga for order: " + event.orderId(), ex);
                }
            });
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
        logger.info("COMPENSATION: Preparing refund command for Order: {} (Reversing Payment)", event.orderId());
        // A transação atual é apenas para garantir o checkAndSave idempotente. 
        // Desacoplamos o I/O de rede do Kafka para rodar APENAS se o commit no banco ocorrer com sucesso.
        org.springframework.transaction.support.TransactionSynchronizationManager.registerSynchronization(
            new org.springframework.transaction.support.TransactionSynchronizationAdapter() {
                @Override
                public void afterCommit() {
                    try {
                        logger.info("Transaction committed. Dispatching Kafka message async...");
                        kafkaTemplate.send(KafkaConfig.TOPIC_PAYMENT_REFUND, event.orderId().toString(), event)
                            .whenComplete((res, ex) -> {
                                if (ex != null) {
                                    logger.error("Failed to emit compensation for Order: " + event.orderId() + " after commit", ex);
                                }
                            });
                    } catch (Exception e) {
                        logger.error("Failed to execute async Kafka publish after commit", e);
                    }
                }
            }
        );
    }
}
